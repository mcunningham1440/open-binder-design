"""Offline model selection, immutable thread identity and retained IAM upgrade."""
import copy
import json
import os
from pathlib import Path
import tempfile
from unittest.mock import patch

from agent import controller, models
from infra.aws import deploy
from infra.inputs import config


def check():
    with tempfile.TemporaryDirectory(prefix='obd-models-') as directory, \
            patch('socket.socket.connect', side_effect=AssertionError('Offline check forbids network')):
        root = Path(directory)
        plan_path = root / 'experiment.json'
        plan = config.load_plan()
        with patch.object(models, 'PLAN', plan_path), patch.object(config, 'PLAN', plan_path), \
                patch.object(controller, 'STATE_DIR', root), \
                patch.dict(os.environ, {'BEDROCK_MODEL_ID': '', 'BEDROCK_REGION': ''}):
            for index, model_id in enumerate(models.MODELS):
                plan['model'] = model_id
                plan_path.write_text(json.dumps(plan))
                assert config.load_plan()['model'] == model_id
                assert models.settings() == (model_id, plan['bedrock_region'])
                thread = 'model-' + str(index)
                controller.thread_model(thread, *models.settings())
                controller.thread_model(thread, *models.settings())
                other_region = next(region for region in models.REGIONS if region != plan['bedrock_region'])
                for other, region in [(other, plan['bedrock_region']) for other in models.MODELS if other != model_id] + [(model_id, other_region)]:
                    try:
                        controller.thread_model(thread, other, region)
                    except ValueError as exc:
                        assert 'immutable' in str(exc)
                    else:
                        raise AssertionError('Thread model/region changed')
                assert not (root / 'timers').exists()
                writes = []
                class Secrets:
                    def put_secret_value(self, **request):
                        writes.append(request)
                # Exercise the deployment handoff with fake references and no tracing secrets.
                with patch.dict(os.environ, {}, clear=True), patch.object(deploy, 'aws', return_value=Secrets()):
                    deploy.update_secrets({'SecretArn': 'worker', 'ControllerSecretArn': 'controller'})
                assert json.loads(writes[1]['SecretString']) == {
                    'BEDROCK_MODEL_ID': model_id, 'BEDROCK_REGION': plan['bedrock_region']}
                # Named deployments keep both host roles in the same isolated
                # trace project, with independent model secret resources.
                writes.clear()
                with patch.dict(os.environ, {'LANGSMITH_PROJECT': 'offline'}, clear=True), \
                        patch.object(deploy, 'aws', return_value=Secrets()):
                    for name in ('parallel-a', 'parallel-b'):
                        deploy.update_secrets({'SecretArn': 'worker-' + name,
                            'ControllerSecretArn': 'controller-' + name, 'Deployment': name})
                for offset, name in ((0, 'parallel-a'), (2, 'parallel-b')):
                    assert [w['SecretId'] for w in writes[offset:offset + 2]] == ['worker-' + name, 'controller-' + name]
                    assert all(json.loads(w['SecretString'])['LANGSMITH_PROJECT'] == 'offline-' + name
                               for w in writes[offset:offset + 2])
            with patch.dict(os.environ, {'BEDROCK_MODEL_ID': models.DEFAULT_MODEL, 'BEDROCK_REGION': 'us-east-2'}):
                assert models.settings() == (models.DEFAULT_MODEL, 'us-east-2')
            for key, value in [('model', 'unreviewed'), ('bedrock_region', 'eu-west-1')]:
                invalid = {**plan, key: value}
                plan_path.write_text(json.dumps(invalid))
                try:
                    config.load_plan()
                except ValueError:
                    pass
                else:
                    raise AssertionError('Invalid model configuration accepted')
            (root / 'timers').mkdir()
            (root / 'timers/legacy.json').write_text('{}')
            try:
                controller.thread_model('legacy', 'us.zai.glm-5.3', 'us-west-2')
            except ValueError as exc:
                assert 'Legacy' in str(exc)
            else:
                raise AssertionError('Legacy thread silently switched model')
            controller.thread_model('legacy', models.DEFAULT_MODEL, 'us-west-2')

        untouched = {'Effect': 'Allow', 'Action': ['s3:GetObject', 's3:PutObject'], 'Resource': 'arn:aws:s3:::control/jobs/*'}
        document = {'Version': '2012-10-17', 'Statement': [
            {'Effect': 'Allow', 'Action': ['bedrock:InvokeModel', 'bedrock:InvokeModelWithResponseStream', 'bedrock:GetInferenceProfile'],
             'Resource': models.model_resources('123456789012', 'us-west-2', (models.DEFAULT_MODEL,))}, untouched]}
        created, deleted = [], []
        class IAM:
            def get_policy(self, **_):
                return {'Policy': {'DefaultVersionId': 'v5'}}
            def get_policy_version(self, **_):
                return {'PolicyVersion': {'Document': copy.deepcopy(document)}}
            def list_policy_versions(self, **_):
                return {'Versions': [{'VersionId': f'v{i}', 'IsDefaultVersion': i == 5, 'CreateDate': i} for i in range(1, 6)]}
            def delete_policy_version(self, **request):
                deleted.append(request)
            def create_policy_version(self, **request):
                created.append(request)
                document.update(json.loads(request['PolicyDocument']))
        with patch.object(deploy, 'aws', return_value=IAM()):
            deployment = {'ControllerPolicyArn': 'arn:aws:iam::123456789012:policy/control', 'Account': '123456789012'}
            deploy.update_controller_models(deployment)
            deploy.update_controller_models(deployment)
        assert len(created) == len(deleted) == 1 and deleted[0]['VersionId'] == 'v1'
        assert created[0]['SetAsDefault'] is True
        assert document['Statement'][1] == untouched
        resources = document['Statement'][0]['Resource']
        assert len(resources) == 6 * len(models.MODELS) and not any('*' in r for r in resources)
        for region in models.REGIONS:
            assert set(models.model_resources('123456789012', region)) <= set(resources)
    print('Offline selection, frozen thread identity, scoped IAM upgrade and idempotence passed for every model.')


if __name__ == '__main__':
    check()
