"""Offline acquisition integration: real runner/state/CFN orchestration, intercepted AWS.

No network, resource provisioning, model calls, or changes to the configured run.
AWS request parameters are checked against the pinned botocore service models.
Host restoration is intercepted at the remote-execution boundary; GPU validation
and actual CloudFormation resource creation still require a live run.
"""
from contextlib import contextmanager, ExitStack, chdir
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
import subprocess
import sys
import tempfile
from unittest.mock import patch
from uuid import UUID

from langsmith import Client
from langsmith.utils import LangSmithConflictError, LangSmithRequestTimeout
from requests import Response

import boto3
from botocore.client import BaseClient
from botocore.exceptions import ClientError, ReadTimeoutError
from botocore.validate import validate_parameters

from infra import run
from infra.aws import campaign, deploy
from infra.aws.tracing import project_intent
from agent.tracing import activate_project
from infra.aws.recovery.installation import recover as recover_installation
from infra.inputs import config
from infra.inputs.config import gpu_source, load_plan, deployment_dir, deployment_id

ACCOUNT = '123456789012'
SNAPSHOT = 'snap-00000000000000001'
RESERVATION = 'cr-00000000000000001'
GPU = 'i-00000000000000001'
CPU = 'i-00000000000000002'
SUBNETS = {'subnet-0000000000000000' + z: 'us-west-2' + z for z in 'abcd'}
TRACING_SETTINGS = {'LANGSMITH_API_KEY': 'offline-placeholder', 'LANGSMITH_ENDPOINT': 'https://tracing.invalid',
                    'LANGSMITH_WORKSPACE_ID': '00000000-0000-0000-0000-000000000001',
                    'LANGSMITH_PROJECT': 'ignored-operator-name'}


class InterceptedProjects:
    """Exercise the pinned SDK's real create/read serialization without network."""
    def __init__(self):
        self.projects, self.calls = {}, []
        self.after_create = None

    def request(self, client, method, path, **kwargs):
        assert path.endswith('/sessions')
        assert client.api_url == TRACING_SETTINGS['LANGSMITH_ENDPOINT']
        self.calls.append((method, path))
        if method == 'GET':
            name = kwargs['params']['name']
            data = [self.projects[name]] if name in self.projects else []
        else:
            assert method == 'POST' and not kwargs['params'].get('upsert')
            data = json.loads(kwargs['data'])
            name = data['name']
            intent = saved_run()['tracing_project']
            assert intent['status'] == 'pending' and intent['name'] == name
            if name in self.projects:
                raise LangSmithConflictError('Existing project')
            data.update(tenant_id=TRACING_SETTINGS['LANGSMITH_WORKSPACE_ID'],
                        start_time='2026-11-08T00:00:00Z', reference_dataset_id=None)
            self.projects[name] = deepcopy(data)
            failure, self.after_create = self.after_create, None
            if failure == 'lost':
                raise LangSmithRequestTimeout('Accepted create response lost')
            if failure == 'race':
                self.projects[name]['extra']['metadata'] = {'allocation_id': 'another-campaign'}
                raise LangSmithConflictError('Concurrent project creation')
        response = Response()
        response.status_code = 200
        response._content = json.dumps(data).encode()
        return response


class InterceptedAWS:
    def __init__(self, gpu=GPU, cpu=CPU):
        self.now = datetime.now(timezone.utc)
        self.block = dict(CapacityReservationId=RESERVATION, OwnerId=ACCOUNT,
            InstanceType='p5.4xlarge', InstancePlatform='Linux/UNIX', Tenancy='default',
            ReservationType='capacity-block', InstanceMatchCriteria='targeted',
            AvailabilityZone='us-west-2b', State='scheduled', AvailableInstanceCount=0,
            StartDate=self.now + timedelta(hours=2), EndDate=self.now + timedelta(hours=26))
        self.stack = None
        self.worker = None
        self.gpu = gpu
        self.cpu = {'InstanceId': cpu, 'State': {'Name': 'running'}}
        self.creates = []
        self.deletes = 0
        self.stops = []
        self.fail_capacity = False
        self.interrupt_create = False
        self.restores = 0
        self.objects = {}
        self.stack_resources = []
        self.corrupt_archive_readback = False
        self.projects = InterceptedProjects()

    def invoke(self, client, operation, params):
        validate_parameters(params, client.meta.service_model.operation_model(operation).input_shape)
        if operation == 'DescribeSnapshots':
            return {'Snapshots': [{'SnapshotId': SNAPSHOT, 'OwnerId': ACCOUNT, 'State': 'completed',
                'VolumeSize': 600, 'Tags': [{'Key': 'CPURestoreVerified', 'Value': 'true'}]}]}
        if operation == 'DescribeSubnets':
            return {'Subnets': [{'SubnetId': key, 'AvailabilityZone': SUBNETS[key],
                                'VpcId': 'vpc-00000000000000001'} for key in params['SubnetIds']]}
        if operation == 'DescribeImages':
            return {'Images': [{'State': 'available', 'PlatformDetails': 'Linux/UNIX'}]}
        if operation == 'DescribeCapacityReservations':
            assert params['CapacityReservationIds'] == [RESERVATION]
            return {'CapacityReservations': [deepcopy(self.block)]}
        if operation == 'DescribeInstances':
            return {'Reservations': [{'Instances': [deepcopy(self.cpu if key == self.cpu['InstanceId'] else self.worker)
                                                    for key in params['InstanceIds']]}]}
        if operation == 'StopInstances':
            self.stops.extend(params['InstanceIds'])
            if self.cpu['InstanceId'] in params['InstanceIds']:
                self.cpu['State']['Name'] = 'stopped'
            return {'StoppingInstances': []}
        if operation == 'DescribeStacks':
            if self.stack is None:
                raise ClientError({'Error': {'Code': 'ValidationError', 'Message': 'Stack does not exist'}}, operation)
            return {'Stacks': [deepcopy(self.stack)]}
        if operation == 'ValidateTemplate':
            return {}
        if operation == 'CreateStack':
            assert self.stack is None, 'Duplicate stack acquisition'
            values = {p['ParameterKey']: p['ParameterValue'] for p in params['Parameters']}
            self.creates.append(values)
            self.stack = {'StackStatus': 'ROLLBACK_COMPLETE' if self.fail_capacity else 'CREATE_COMPLETE',
                'Outputs': [{'OutputKey': 'InstanceId', 'OutputValue': self.gpu},
                            {'OutputKey': 'ModelVolumeId', 'OutputValue': 'vol-00000000000000001'}]}
            self.worker = {'InstanceId': self.gpu, 'InstanceType': values['InstanceType'],
                'SubnetId': values['SubnetId'], 'Placement': {'AvailabilityZone': values['AvailabilityZone']},
                'State': {'Name': 'running'}}
            if values['CapacityReservationId']:
                self.worker.update(InstanceLifecycle='capacity-block', CapacityReservationId=values['CapacityReservationId'])
            if self.interrupt_create:
                self.interrupt_create = False
                raise ReadTimeoutError(endpoint_url='https://cloudformation.invalid')
            return {'StackId': 'offline-stack'}
        if operation == 'DescribeStackEvents':
            instance = (self.worker or {}).get('InstanceType', 'p5.4xlarge')
            return {'StackEvents': [{'LogicalResourceId': 'Worker', 'ResourceStatus': 'CREATE_FAILED',
                'ResourceStatusReason': 'We currently do not have sufficient ' + instance + ' capacity'}]}
        if operation == 'ListStackResources':
            return {'StackResourceSummaries': self.stack_resources}
        if operation == 'PutObject':
            self.objects[params['Bucket'], params['Key']] = params['Body']
            return {}
        if operation == 'GetObject':
            data = self.objects[params['Bucket'], params['Key']]
            return {'Body': BytesIO(b'corrupt' if self.corrupt_archive_readback else data)}
        if operation == 'DeleteStack':
            self.deletes += 1
            self.stack = None
            return {}
        raise AssertionError('Unexpected AWS call: ' + operation)

    def restore(self):
        self.restores += 1


@contextmanager
def scenario(source, configured_plan=None):
    cloud = InterceptedAWS()
    plan = deepcopy(configured_plan) if configured_plan is not None else load_plan()
    if configured_plan is None:
        plan['evaluation_mode'] = 'immediate'  # Legacy controls; individual cases select deferred/queue mode.
    if configured_plan is None or source['type'] == 'capacity_block':
        plan['instance_type'] = 'p5.4xlarge'
        plan['instance_lifetime_hours'] = (plan['design_budget_seconds'] + plan['evaluation_budget_seconds']) / 3600 + 4
    # Synthetic reservations must fit the selected full campaign, including
    # 24-hour controls, rather than assuming the former six-hour design budget.
    cloud.block['EndDate'] = cloud.block['StartDate'] + timedelta(seconds=
        plan['design_budget_seconds'] + plan['evaluation_budget_seconds'] +
        campaign.BLOCK_END_MARGIN_SECONDS + 4500)
    # The four-AZ fixture must stay independent of the operator's selected region.
    plan.update(region='us-west-2', bedrock_region='us-west-2',
                availability_zones=list(SUBNETS.values()), gpu_source=source)
    session = boto3.Session(region_name='us-west-2', aws_access_key_id='offline', aws_secret_access_key='offline')
    base = {'Account': ACCOUNT, 'SubnetId': next(iter(SUBNETS)), 'SecurityGroupId': 'sg-00000000000000001',
            'WorkerProfile': 'offline-worker', 'ControllerInstanceId': CPU}
    if deployment_id(plan):
        base['Deployment'] = deployment_id(plan)
    with tempfile.TemporaryDirectory(prefix='obd-acquisition-') as directory, ExitStack() as stack:
        folder = Path(directory)
        (folder / 'subnets.json').write_text(json.dumps(list(SUBNETS)))
        for obj, name, value in [(run, 'plan', plan), (run, 'STATE', folder / 'shakeout.json'),
                (campaign, 'base', base), (campaign, 'state', {}), (campaign, 'STATE', folder / 'campaign.json'),
                (deploy, 'REGION', 'us-west-2'), (deploy, 'SESSION', session)]:
            stack.enter_context(patch.object(obj, name, value, create=True))
        stack.enter_context(patch.object(BaseClient, '_make_api_call',
            lambda client, operation, params: cloud.invoke(client, operation, params)))
        stack.enter_context(patch('socket.socket.connect', side_effect=AssertionError('Network forbidden')))
        stack.enter_context(patch.object(run, 'bedrock_check', return_value=TRACING_SETTINGS))
        stack.enter_context(patch.object(Client, 'request_with_retries',
            lambda client, *args, **kwargs: cloud.projects.request(client, *args, **kwargs)))
        stack.enter_context(patch.object(campaign, 'restore', side_effect=cloud.restore))
        stack.enter_context(patch.object(campaign, 'supervised', side_effect=AssertionError('No model calls')))
        yield cloud


def saved_run():
    return json.loads(run.STATE.read_text())


def rejected(action, message):
    try:
        action()
    except (ValueError, RuntimeError) as exc:
        assert message in str(exc), str(exc)
    else:
        raise AssertionError('Expected rejection: ' + message)


def evaluation_budgets():
    template = json.loads(config.PLAN.read_text())
    template.pop('evaluation_budget_seconds', None)
    template.update(evaluation_mode='immediate')
    rates = template['evaluation_seconds_per_design']
    with tempfile.TemporaryDirectory(prefix='obd-budget-') as directory, \
            patch.object(config, 'PLAN', Path(directory) / 'experiment.json'):
        for instance, model in config.GPU_MODELS.items():
            config.PLAN.write_text(json.dumps({**template, 'instance_type': instance}))
            assert config.gpu_model(load_plan()) == model
        for instance in ('g6.8xlarge', 'g6e.4xlarge', 'g6e.8xlarge', 'g6e.12xlarge', 'p5.48xlarge', None, []):
            config.PLAN.write_text(json.dumps({**template, 'instance_type': instance}))
            rejected(load_plan, 'instance_type')
        for target in ('trem2', 'bhrf1', 'tnfa', 'vegfa', 'egfr'):
            for count in (1, 5, 30):
                config.PLAN.write_text(json.dumps({**template, 'target': target,
                    'brief_file': f'agent/prompts/targets/{target}.toml', 'num_designs': count}))
                plan = load_plan()
                expected = count * rates[target]
                assert plan['evaluation_budget_seconds'] == expected
                assert config.evaluation_policy(plan)['evaluation_budget_seconds'] == expected
                assert 'evaluation_seconds_per_design' not in plan  # Freeze only the resolved total.
        for invalid in (None, [], 480, True, {}, {'egfr': 1440},
                        {key: value for key, value in rates.items() if key != 'egfr'},
                        {**rates, 'unknown': 240}, {**rates, 'default': 480},
                        *({**rates, 'bhrf1': value} for value in (0, -1, True, 1.5, '240', None))):
            config.PLAN.write_text(json.dumps({**template, 'evaluation_seconds_per_design': invalid}))
            rejected(load_plan, 'evaluation_seconds_per_design')
        config.PLAN.write_text(json.dumps({**template, 'evaluation_seconds_per_design_overrides': {'egfr': 1440}}))
        rejected(load_plan, 'was removed')
        config.PLAN.write_text(json.dumps({**template, 'evaluation_budget_seconds': 21600}))
        rejected(load_plan, 'not both')
        resolved = {key: value for key, value in template.items() if key != 'evaluation_seconds_per_design'}
        config.PLAN.write_text(json.dumps(resolved))
        rejected(load_plan, 'Select evaluation_seconds_per_design')
        config.PLAN.write_text(json.dumps({**resolved, 'evaluation_budget_seconds': 21600}))
        assert load_plan()['evaluation_budget_seconds'] == 21600
        assert config.evaluation_policy(load_plan())['evaluation_budget_seconds'] == 21600
        policy_file = Path(directory) / 'evaluation.json'
        for key in ('evaluation_seconds_per_design', 'evaluation_seconds_per_design_overrides'):
            policy_file.write_text(json.dumps({**json.loads((config.ROOT / plan['evaluation_policy']).read_text()),
                key: rates}))
            rejected(lambda: config.evaluation_policy({**plan, 'evaluation_policy': str(policy_file)}),
                     'budget belong only in experiment.json')

    # Exercise the actual acquisition and design-admission boundaries with the
    # resolved 30-design budget, intercepted AWS and no remote model execution.
    with scenario({'type': 'capacity_block', 'reservation_id': RESERVATION}, plan) as cloud:
        required = plan['design_budget_seconds'] + 43200 + 900
        cloud.block.update(State='active', AvailableInstanceCount=1, StartDate=cloud.now - timedelta(minutes=1),
            EndDate=cloud.now + timedelta(seconds=required + campaign.BLOCK_END_MARGIN_SECONDS + 1))
        run.configure(SNAPSHOT)
        state = saved_run()
        assert state['plan']['evaluation_budget_seconds'] == 43200
        with patch('time.time', return_value=cloud.now.timestamp() + 2):
            rejected(lambda: run.advance(state), 'Insufficient Capacity Block time')
        assert not cloud.creates
        with patch('time.time', return_value=cloud.now.timestamp()):
            run.advance(state)
        assert len(cloud.creates) == 1 and state['phase'] == 'acquired'
        deadline = datetime.fromisoformat(campaign.state['deadline']).replace(tzinfo=timezone.utc).timestamp()
        state['phase'] = 'ready'
        with patch.object(campaign, 'supervised') as start:
            with patch('time.time', return_value=deadline - required + 1):
                rejected(lambda: run.advance(state), 'Insufficient remaining infrastructure lifetime')
            assert not start.called and state['phase'] == 'ready'
            with patch('time.time', return_value=deadline - required - 1):
                run.advance(state)
            assert start.call_count == 1 and state['phase'] == 'search'
    print('Evaluation budgets: complete target mapping, no fallback, frozen totals and admission boundaries passed offline')


def archival_only_admission():
    """Actual reserved acquisition/start with a fixed early cutoff and unchanged clock."""
    source = {'type':'capacity_block','reservation_id':RESERVATION}
    supervised = campaign.supervised
    with scenario(source) as cloud:
        cutoff = cloud.now + timedelta(hours=3)
        run.plan.update(deployment='archive-control', archive_only_at=cutoff.isoformat(), archival_reserve_seconds=3600)
        cloud.block.update(State='active', AvailableInstanceCount=1,
            StartDate=cloud.now-timedelta(hours=1), EndDate=cloud.now+timedelta(hours=6))
        run.configure(SNAPSHOT)
        state = saved_run()
        run.advance(state)
        assert len(cloud.creates)==1 and state['phase']=='acquired'
        assert state['plan']['design_budget_seconds']==run.plan['design_budget_seconds']
        state['phase']='ready'
        with patch.object(campaign,'supervised') as start:
            run.advance(state)
            assert state['phase']=='search' and start.call_args.args[0].archive_only_at==cutoff.timestamp()
            args = start.call_args.args[0]
            assert args.budget==run.plan['design_budget_seconds']
        with patch.object(campaign,'send',return_value='control-command') as send, patch.object(campaign,'await_command'):
            supervised(args)
            import base64
            import re
            payload=re.search("data=base64.b64decode\('([^']+)'\)",send.call_args.args[1])[1]
            assert json.loads(base64.b64decode(payload))['budget_seconds']==args.budget
            assert 'infra.runtime.readiness' in send.call_args_list[-2].args[1]
            assert args.archival_reserve_seconds == 3600
            saved_deadline = campaign.state['deadline']
            campaign.state['deadline'] = datetime.fromtimestamp(cutoff.timestamp()+3600, timezone.utc).isoformat()
            supervised(args)  # Exact admitted boundary, without double-counting reserve.
            campaign.state['deadline'] = saved_deadline
            args.archive_only_at = None
            rejected(lambda:supervised(args),'Compute guard is too short')
        assert config.archival_reserve_seconds({}) == 7200
        rejected(lambda:config.archival_reserve_seconds({'archival_reserve_seconds':3600}), 'requires archive_only_at')
        for invalid in (0, 3599, True, 3600.5, '3600'):
            rejected(lambda:config.archival_reserve_seconds({**run.plan,'archival_reserve_seconds':invalid}), 'at least 3600')
        with patch('time.time',return_value=cutoff.timestamp()+1):
            rejected(run.admission_seconds,'cutoff has already passed')
        run.plan['archive_only_at']=(cloud.now+timedelta(hours=5, minutes=30)).isoformat()
        with patch.object(campaign,'supervised') as start:
            rejected(lambda:run.advance({**state,'phase':'ready'}),'Insufficient remaining infrastructure lifetime')
            assert not start.called
        cloud.stack = None
        rejected(lambda:run.acquire({**state,'phase':'waiting','capacity_block':campaign.capacity_terms(cloud.block)}),
                 'Insufficient Capacity Block time')
        assert len(cloud.creates)==1
        for changed in ({'archive_only_at':None}, {'archive_only_at':'2026-11-09T08:00:00'},
                        {'deployment':''}, {'gpu_source':{'type':'on_demand'}}):
            rejected(lambda:config.archive_only_at({**run.plan,**changed}),
                     'deployment' if changed=={'deployment':''} else 'archive_only_at')
    print('Offline archival-only admission passed: short reservation, original clock and explicit timezone/deployment/source boundaries.')


def parallel_deployments():
    """Interleave two real operator CLIs in one region; intercept only cloud/host I/O."""
    template = json.loads(config.PLAN.read_text())
    clouds = {name: InterceptedAWS(gpu=f'i-{index:017x}', cpu=f'i-{index + 2:017x}')
              for index, name in enumerate(('parallel-a', 'parallel-b'), 1)}
    plans, requests = {}, []
    session = boto3.Session(region_name='us-west-2', aws_access_key_id='offline', aws_secret_access_key='offline')

    def invoke(client, operation, params):
        validate_parameters(params, client.meta.service_model.operation_model(operation).input_shape)
        name = deployment_id(load_plan())
        cloud = clouds[name]
        requests.append((name, operation, deepcopy(params)))
        if operation == 'GetCallerIdentity':
            return {'Account': ACCOUNT}
        if operation == 'DescribeStacks':
            requested = params['StackName']
            assert requested in {deploy.stack_name(k, plans[name]) for k in ('base', 'controller', 'campaign')}
            if requested == deploy.stack_name('base', plans[name]):
                outputs = dict(SubnetId=next(iter(SUBNETS)), SecurityGroupId='sg-' + name,
                    Bucket='artifacts-' + name, WorkerProfile='worker-' + name,
                    ControllerProfile='controller-' + name, ControllerSecretArn='secret-' + name)
                return {'Stacks': [{'Outputs': [{'OutputKey': k, 'OutputValue': v} for k, v in outputs.items()]}]}
            if requested == deploy.stack_name('controller', plans[name]):
                return {'Stacks': [{'Outputs': [{'OutputKey': 'InstanceId', 'OutputValue': cloud.cpu['InstanceId']}]}]}
        if operation in ('CreateStack', 'DeleteStack', 'DescribeStackEvents'):
            assert params['StackName'] == deploy.stack_name('campaign', plans[name])
        if operation in ('DescribeInstances', 'StopInstances'):
            assert set(params['InstanceIds']) <= {cloud.gpu, cloud.cpu['InstanceId']}
        return cloud.invoke(client, operation, params)

    with tempfile.TemporaryDirectory(prefix='obd-parallel-') as directory, ExitStack() as stack:
        root = Path(directory)
        for obj, attr, value in [(run, 'ROOT', root), (campaign, 'ROOT', root), (deploy, 'ROOT', root),
                (config, 'PLAN', root / 'experiment.json'), (run, 'STATE', None), (run, 'plan', None),
                (campaign, 'STATE', None), (campaign, 'STACK', campaign.STACK),
                (campaign, 'base', {}), (campaign, 'state', {}), (deploy, 'BASE', deploy.BASE),
                (deploy, 'CPU', deploy.CPU), (deploy, 'CONFIG_FILE', deploy.CONFIG_FILE),
                (deploy, 'REGION', deploy.REGION), (deploy, 'SESSION', session)]:
            stack.enter_context(patch.object(obj, attr, value, create=True))
        stack.enter_context(patch.object(campaign.boto3, 'Session', return_value=session))
        stack.enter_context(patch.object(BaseClient, '_make_api_call', invoke))
        stack.enter_context(patch.object(run, 'preflight'))
        stack.enter_context(patch.object(run, 'bedrock_check', return_value=TRACING_SETTINGS))
        projects = InterceptedProjects()
        stack.enter_context(patch.object(Client, 'request_with_retries',
            lambda client, *args, **kwargs: projects.request(client, *args, **kwargs)))
        handoff = stack.enter_context(patch.object(run, 'handoff'))
        stack.enter_context(patch.object(campaign, 'restore'))
        stack.enter_context(patch.object(campaign, 'archive_worker', return_value={'verified': True}))

        def cli(name, operation, *options):
            config.PLAN.write_text(json.dumps(plans[name]))
            with patch.object(sys, 'argv', ['infra/run.py', operation, '--snapshot', SNAPSHOT, *options]):
                run.main()

        for name, cloud in clouds.items():
            plans[name] = {**template, 'deployment': name, 'thread': name, 'region': 'us-west-2',
                'instance_type': 'p5.4xlarge', 'instance_lifetime_hours': 48,
                'availability_zones': list(SUBNETS.values()),
                'gpu_source': {'type': 'capacity_block', 'reservation_id': RESERVATION}}
            cloud.block.update(State='active', AvailableInstanceCount=2,
                StartDate=cloud.now - timedelta(hours=1), EndDate=cloud.now + timedelta(days=4))
            folder = deployment_dir(plans[name], root)
            folder.mkdir(parents=True)
            (folder / 'subnets.json').write_text(json.dumps(list(SUBNETS)))
            cli(name, 'configure')
            cli(name, 'advance', '--acquire-only')
            deadline = campaign.state['deadline']
            cli(name, 'advance', '--acquire-only')
            assert campaign.state['deadline'] == deadline and not handoff.called
            assert saved_run()['phase'] == 'acquired'
            assert campaign.state['deployment'] == name
            assert campaign.base['ControllerInstanceId'] == cloud.cpu['InstanceId']
            assert deploy.CONFIG_FILE == folder / 'aws.json'
            assert json.loads(deploy.CONFIG_FILE.read_text())['TracingProject'] == saved_run()['tracing_project']
        assert len(clouds['parallel-a'].creates) == len(clouds['parallel-b'].creates) == 1
        for name in clouds:
            cli(name, 'advance')
        assert handoff.call_count == 2
        assert len(projects.projects) == 2
        assert sorted(projects.projects)[1] == sorted(projects.projects)[0] + '-2'
        assert not (root / '.open-binder-design/aws.json').exists()

        a = deployment_dir(plans['parallel-a'], root)
        b = deployment_dir(plans['parallel-b'], root)
        original = (a / 'shakeout.json').read_bytes()
        for changed in ({'phase': 'search'}, {'lifecycle': {'handoff': 'pending'}}):
            state = json.loads(original); state.update(changed)
            (a / 'shakeout.json').write_text(json.dumps(state))
            invalid = (a / 'shakeout.json').read_bytes()
            rejected(lambda: cli('parallel-a', 'advance', '--acquire-only'), 'locally owned')
            assert (a / 'shakeout.json').read_bytes() == invalid and not clouds['parallel-a'].stops
        (a / 'shakeout.json').write_bytes(original)
        before = {p.name: p.read_bytes() for p in b.iterdir() if p.is_file()}
        # A held operator lock must block A, while B can still read its own state.
        with (a / 'shakeout.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            count = len(requests)
            cli('parallel-a', 'down')
            assert len(requests) == count
            cli('parallel-b', 'status')
            assert len(requests) == count  # Local status never calls AWS.
        cli('parallel-a', 'down')
        assert clouds['parallel-a'].deletes == 1 and clouds['parallel-a'].stops == [clouds['parallel-a'].cpu['InstanceId']]
        assert clouds['parallel-b'].stack is not None and not clouds['parallel-b'].stops
        assert {p.name: p.read_bytes() for p in b.iterdir() if p.is_file()} == before
        # Copied records cannot bind another deployment to the surviving worker.
        wrong = json.loads((b / 'campaign.json').read_text())
        wrong['deployment'] = 'parallel-a'
        (b / 'campaign.json').write_text(json.dumps(wrong))
        rejected(lambda: cli('parallel-b', 'advance'), 'selected deployment')

        for invalid in ('', 'UPPER', '../other', 'a/b', 'a' * 25, None):
            rejected(lambda: deployment_id({'deployment': invalid}), 'deployment')
        assert deployment_dir({'account': ACCOUNT, 'region': 'us-west-2'}, root) == root / '.open-binder-design/deployments' / ACCOUNT / 'us-west-2'
        # Preparation refuses active/retained deployments before touching secrets.
        with patch.object(deploy, 'update_secrets', side_effect=AssertionError('Must not update secrets')):
            rejected(lambda: deploy.deploy('us-west-2a', 'parallel-b'), 'retained worker')
            clouds['parallel-b'].stack = None
            rejected(lambda: deploy.deploy('us-west-2a', 'parallel-b'), 'must be stopped')
    print('Offline parallel CLI isolation passed: two controllers/workers, same reservation, independent locks/state, cleanup and copied-state rejection.')


def tracing_projects():
    plan = {**load_plan(), 'model': 'us.zai.glm-5.3', 'target': 'trem2'}
    # Midnight UTC is still the preceding date in Pacific time (including DST).
    stamp = datetime(2026, 11, 9, 0, 30, tzinfo=timezone.utc).timestamp()
    assert project_intent(plan, stamp)['name'] == 'binder-design-trem2-glm5.3-11082026'
    assert project_intent({**plan, 'model': 'us.moonshotai.kimi-k3'}, stamp)['name'] == 'binder-design-trem2-kimi-k3-11082026'
    assert project_intent({**plan, 'model': 'us.moonshotai.kimi-k3.1'}, stamp)['name'] == 'binder-design-trem2-kimi-k3.1-11082026'
    with scenario({'type': 'on_demand'}) as cloud, patch('time.time', return_value=stamp):
        cloud.projects.after_create = 'lost'
        try:
            run.configure(SNAPSHOT)
        except LangSmithRequestTimeout:
            pass
        else:
            raise AssertionError('Expected uncertain project creation')
        pending = saved_run()
        rejected(lambda: run.acquire(pending), 'rerun configure')
        assert not cloud.creates and len(cloud.projects.projects) == 1
        with patch.object(run, 'bedrock_check', return_value={**TRACING_SETTINGS, 'LANGSMITH_ENDPOINT': 'https://changed.invalid'}):
            rejected(lambda: run.configure(SNAPSHOT), 'endpoint/workspace changed')
        # Resume the original candidate even after the calendar changes.
        with patch('time.time', return_value=stamp + 86400):
            run.configure(SNAPSHOT)
        ready = saved_run()['tracing_project']
        assert ready['status'] == 'ready' and ready['name'] == pending['tracing_project']['name']
        assert UUID(ready['id']) and len(cloud.projects.projects) == 1
        before = len(cloud.projects.calls)
        run.configure(SNAPSHOT)
        assert len(cloud.projects.calls) == before
        assert campaign.base['TracingProject'] == ready
        # A pending configure is recoverable through the CLI, never a failed run.
        with patch.object(run, 'load_plan', return_value=run.plan), \
                patch.object(campaign, 'initialize', return_value=(campaign.base, campaign.state)), \
                patch.object(sys, 'argv', ['infra/run.py', 'advance']), \
                patch.object(run, 'deployment_dir', return_value=run.STATE.parent):
            run.save(pending)
            rejected(run.main, 'rerun configure')
            assert saved_run()['phase'] == 'waiting'
            run.save({**pending, 'tracing_project': ready})
        with patch.dict(os.environ, {'LANGSMITH_PROJECT': 'wrong-name'}):
            activate_project({'TracingProject': ready})
            assert os.environ['LANGSMITH_PROJECT'] == ready['name']
            assert os.environ['LANGSMITH_ENDPOINT'] == ready['endpoint']
            assert os.environ['LANGSMITH_WORKSPACE_ID'] == ready['workspace_id']
            rejected(lambda: activate_project({'TracingProject': pending['tracing_project']}), 'not ready')
        # Legacy frozen runs never allocate a project retroactively.
        legacy = saved_run(); del legacy['tracing_project']; run.save(legacy)
        run.configure(SNAPSHOT)
        assert len(cloud.projects.calls) == before and 'tracing_project' not in saved_run()

    with scenario({'type': 'on_demand'}) as cloud:
        cloud.projects.after_create = 'race'
        run.configure(SNAPSHOT)
        record = saved_run()['tracing_project']
        assert record['name'] == record['stem'] + '-2' and len(cloud.projects.projects) == 2
        existing = deepcopy(cloud.projects.projects)
        # Another campaign on the same date gets -3 and leaves both projects intact.
        run.STATE.unlink()
        run.configure(SNAPSHOT)
        assert saved_run()['tracing_project']['name'] == record['stem'] + '-3'
        assert all(cloud.projects.projects[name] == value for name, value in existing.items())

    with scenario({'type': 'on_demand'}) as cloud:
        original_save = run.save
        def interrupted_save(state):
            if state['tracing_project']['status'] == 'ready':
                raise OSError('Crash before persisting ready state')
            original_save(state)
        with patch.object(run, 'save', side_effect=interrupted_save):
            try:
                run.configure(SNAPSHOT)
            except OSError:
                pass
            else:
                raise AssertionError('Expected interrupted local commit')
        assert saved_run()['tracing_project']['status'] == 'pending'
        run.configure(SNAPSHOT)
        assert saved_run()['tracing_project']['status'] == 'ready' and len(cloud.projects.projects) == 1
    print('Offline project allocation passed: Pacific date, labels, collisions, lost responses, restart reuse, pending acquisition gate and legacy preservation.')


def project_installation():
    """Real install script generation and config writes with host/cloud I/O intercepted."""
    with scenario({'type': 'on_demand'}), tempfile.TemporaryDirectory(prefix='obd-project-install-') as directory:
        run.configure(SNAPSHOT)
        project = saved_run()['tracing_project']
        campaign.base.update(Region='us-west-2', Bucket='offline-artifacts', SecretArn='offline-worker')
        campaign.state['outputs'] = {'InstanceId': GPU}
        scripts = []
        with patch.object(campaign, 'bundle', return_value='bootstrap/control.tar.gz'), \
                patch.object(campaign, 'send', side_effect=lambda host, script, *a: scripts.append((host, script)) or 'control'), \
                patch.object(campaign, 'await_command'), patch.object(deploy, 'wait_ssm'):
            campaign.install()
        assert [host for host, script in scripts] == [GPU, CPU]
        for host, script in scripts:
            subprocess.run(['bash', '-n'], input=script, text=True, check=True)
        root = Path(directory)
        (root / '.open-binder-design').mkdir()
        # Reused controller receives the new frozen project, replacing stale config.
        (root / '.open-binder-design/aws.json').write_text('{"TracingProject":{"name":"old"}}')
        with chdir(root):
            exec(scripts[1][1].split("python3 - <<'BASE'\n")[1].split('\nBASE')[0], {})
        assert json.loads((root / '.open-binder-design/aws.json').read_text())['TracingProject'] == project
        (root / 'server.crt').write_text('offline-certificate')
        (root / 'server.key').write_text('offline-key-placeholder')
        (root / 'sandbox.json').write_text(json.dumps({'token': 'offline-placeholder', 'private_ip': '127.0.0.1'}))
        installer = (campaign.ROOT / 'infra/runtime/install.sh').read_text().split("python - <<'PY'\n")[1].split('\nPY')[0]
        # Redirect the remote /opt filesystem to this disposable integration workspace.
        installer = installer.replace('/opt/open-binder-design/', str(root) + '/')
        uploads = []
        cloud = SimpleNamespace(put_object=lambda **kwargs: uploads.append(json.loads(kwargs['Body'])))
        with chdir(root), patch.dict(os.environ, {'OPEN_BINDER_DESIGN_BASE': json.dumps(campaign.base), 'CONFIG_KEY': 'offline'}), \
                patch('boto3.client', return_value=cloud), patch('subprocess.check_output', return_value='127.0.0.1'):
            exec(installer, {})
        assert json.loads((root / 'sandbox.json').read_text())['TracingProject'] == project
        assert uploads[0]['TracingProject'] == project and uploads[0]['token'] == 'offline-placeholder'
    print('Offline project installation passed: reused controller, worker config and sandbox connection share the frozen project.')


def check():
    tracing_projects()
    project_installation()
    installation_recovery()
    readiness_recovery()
    parallel_deployments()
    evaluation_budgets()
    archival_only_admission()
    template = (campaign.ROOT/'infra/aws/templates/campaign.yaml').read_text()
    launch, worker = template.split('  CapacityBlockLaunchTemplate:',1)[1].split('  Worker:',1)
    assert 'Condition: UseCapacityBlock' not in launch
    assert 'Throughput: 500' in launch and 'Iops: 6000' in launch
    assert 'BlockDeviceMappings:' not in worker and 'LaunchTemplateId: !Ref CapacityBlockLaunchTemplate' in worker
    on_demand = {'type': 'on_demand'}
    reserved = {'type': 'capacity_block', 'reservation_id': RESERVATION}
    # A template-validation failure has no host or disk to archive, but its
    # ownership/events must be durably preserved before deleting the empty stack.
    with scenario(reserved) as cloud:
        campaign.base['Bucket'] = 'offline-artifacts'
        cloud.stack = {'StackStatus': 'ROLLBACK_COMPLETE', 'StackId': 'empty-validation-control'}
        campaign.state.clear(); campaign.state.update(gpu_source=reserved, snapshot=SNAPSHOT)
        cloud.stack_resources = [{'ResourceType': 'AWS::EC2::Volume'}]
        rejected(campaign.down, 'resource records')
        assert cloud.deletes == 0 and not cloud.objects
        cloud.stack_resources = []; cloud.corrupt_archive_readback = True
        rejected(campaign.down, 'readback mismatch')
        assert cloud.deletes == 0 and cloud.cpu['State']['Name'] == 'running'
        cloud.corrupt_archive_readback = False
        with patch.object(campaign, 'archive_worker', side_effect=AssertionError('No worker exists')):
            campaign.down()
        assert cloud.deletes == 1 and cloud.stack is None and campaign.state['cleanup_verified']
        assert cloud.cpu['State']['Name'] == 'stopped' and campaign.state['failed_acquisition_archive']['sha256']
        assert any(json.loads(data)['stack']['StackId'] == 'empty-validation-control' for data in cloud.objects.values())
    for source in [{}, {'type': 'spot'}, {'type': 'on_demand', 'reservation_id': RESERVATION},
                   {'type': 'capacity_block'}, {'type': 'capacity_block', 'reservation_id': 'wrong'}]:
        rejected(lambda: gpu_source({'gpu_source': source}), 'gpu_source' if source.get('type') != 'capacity_block'
                 else 'reservation_id')
    assert gpu_source({}) == on_demand

    with scenario(on_demand, {**load_plan(), 'instance_type': 'g6e.2xlarge'}) as cloud:
        # L40S follows the same four-AZ retry and restore path; no live AWS calls.
        with patch.dict(run.plan, gpu_source=reserved):
            rejected(lambda: run.configure(SNAPSHOT), 'launch attributes')
        assert not run.STATE.exists() and not cloud.creates
        run.configure(SNAPSHOT, validation_only=True)
        rejected(lambda: run.configure(SNAPSHOT), 'already configured')
        state = saved_run()
        assert state['plan']['instance_type'] == 'g6e.2xlarge'
        assert state['validation_only'] is True
        rejected(lambda: run.handoff(state), 'Validation-only')
        cloud.fail_capacity = True
        run.advance_local(state)
        assert state['phase'] == 'waiting' and len(state['attempts']) == 4
        assert cloud.deletes == 4 and cloud.stack is None
        assert all(p['CapacityReservationId'] == '' for p in cloud.creates)
        cloud.fail_capacity = False
        run.advance_local(state)
        assert state['phase'] == 'acquired' and cloud.restores == 1
        assert len(cloud.creates) == 5
        assert all(p['InstanceType'] == 'g6e.2xlarge' for p in cloud.creates)
        state['phase'] = 'ready'
        run.advance_local(state)  # The scenario forbids any scientific supervisor call.
        assert state['phase'] == 'ready' and 'lifecycle' not in state
    print('On-Demand: four-AZ capacity pass, rollback, later acquisition passed')

    with scenario(on_demand) as cloud:
        campaign.up('m7i.4xlarge', SNAPSHOT, lifetime_hours=18, cpu_only=True)
        assert cloud.creates[0]['CapacityReservationId'] == '' and campaign.state['cpu_only']
        assert cloud.restores == 1
    print('Shared CPU preparation still launches On-Demand')

    with scenario(reserved) as cloud:
        run.configure(SNAPSHOT)
        state = saved_run()
        assert len(state['subnets']) == 1 and SUBNETS[state['subnets'][0]] == 'us-west-2b'
        before = run.STATE.read_bytes()
        run.advance(state)
        assert not cloud.creates and run.STATE.read_bytes() == before
        # Activation can lag the advertised start; still do not create anything.
        with patch('time.time', return_value=cloud.block['StartDate'].timestamp() + 1):
            run.advance(state)
        assert not cloud.creates
        cloud.block.update(State='active', AvailableInstanceCount=0)
        with patch('time.time', return_value=cloud.block['StartDate'].timestamp() + 1):
            run.advance(state)
        assert not cloud.creates
    print('Capacity Block: scheduled/activating/occupied states wait without acquisition')

    with scenario(reserved) as cloud:
        cloud.block.update(State='active', AvailableInstanceCount=1,
                           StartDate=cloud.now - timedelta(minutes=1))
        run.configure(SNAPSHOT)
        state = saved_run()
        cloud.fail_capacity = True
        run.advance(state)
        assert len(cloud.creates) == 1 and len(state['attempts']) == 1 and cloud.deletes == 1
        assert state['phase'] == 'waiting'
        cloud.fail_capacity = False
        run.advance(state)
        assert state['phase'] == 'acquired' and cloud.restores == 1
        assert all(p['CapacityReservationId'] == RESERVATION and p['AvailabilityZone'] == 'us-west-2b'
                   for p in cloud.creates)
    print('Capacity Block launch failure retries only the reserved AZ and ID')

    with scenario(reserved) as cloud:
        cloud.block.update(State='active', AvailableInstanceCount=1,
                           StartDate=cloud.now - timedelta(minutes=1))
        run.configure(SNAPSHOT)
        state = saved_run()
        cloud.interrupt_create = True
        try:
            run.advance(state)
        except ReadTimeoutError:
            pass
        else:
            raise AssertionError('Expected interrupted create response')
        # A fresh process reads only durable state after an uncertain side effect.
        state = saved_run()
        campaign.state = json.loads(campaign.STATE.read_text())
        original_deadline = campaign.state['deadline']
        run.advance(state)
        assert len(cloud.creates) == 1 and cloud.restores == 1 and state['phase'] == 'acquired'
        assert campaign.state['deadline'] == original_deadline
        request = cloud.creates[0]
        assert request['CapacityReservationId'] == RESERVATION and request['AvailabilityZone'] == 'us-west-2b'
        deadline = datetime.fromisoformat(original_deadline).replace(tzinfo=timezone.utc)
        assert 0 <= (cloud.block['EndDate'] - timedelta(seconds=campaign.BLOCK_END_MARGIN_SECONDS) - deadline).total_seconds() < 1
        assert str(int(deadline.timestamp())) in request['Bootstrap']
        subprocess.run(['bash', '-n'], input=request['Bootstrap'], text=True, check=True)
        state['phase'] = 'ready'
        with patch('time.time', return_value=deadline.timestamp() - 3600):
            rejected(lambda: run.advance(state), 'Insufficient remaining infrastructure lifetime')
        cloud.worker['CapacityReservationId'] = 'cr-00000000000000002'
        rejected(campaign.verify_worker, 'selected Capacity Block')
        cloud.worker['CapacityReservationId'] = RESERVATION
        # Expiry must never delete an unarchived workspace or try stopping a terminated GPU.
        cloud.worker['State']['Name'] = 'terminated'
        rejected(campaign.down, 'retain stack and disks')
        assert cloud.stack is not None and cloud.deletes == 0 and cloud.stops == [CPU]
    print('Capacity Block: targeted launch, interrupted-create adoption, fixed deadline, late-start and archive guards passed')

    for field, value, message in [('OwnerId', '000000000000', 'ownership'),
            ('InstanceType', 'p5.48xlarge', 'attributes'), ('InstancePlatform', 'Windows', 'platform'),
            ('AvailabilityZone', 'us-east-2a', 'AZ'), ('State', 'payment-failed', 'not confirmed')]:
        with scenario(reserved) as cloud:
            cloud.block[field] = value
            rejected(lambda: run.configure(SNAPSHOT), message)
            assert not cloud.creates and not run.STATE.exists()
    with scenario(reserved) as cloud:
        run.configure(SNAPSHOT)
        cloud.block['EndDate'] += timedelta(hours=24)
        rejected(lambda: run.advance(saved_run()), 'terms changed')
        assert not cloud.creates
    with scenario(reserved) as cloud:
        cloud.block.update(State='active', AvailableInstanceCount=1, StartDate=cloud.now - timedelta(hours=20),
                           EndDate=cloud.now + timedelta(hours=4))
        run.configure(SNAPSHOT)
        rejected(lambda: run.advance(saved_run()), 'Insufficient Capacity Block time')
        cloud.block['EndDate'] = cloud.now
        rejected(lambda: run.advance(saved_run()), 'usable window has ended')
        assert not cloud.creates
    print('Reservation mismatch, changed terms, late launch and expired block rejected without cloud mutations')


def installation_recovery():
    """Drive retained installation, failure fencing and evidence through real AWS clients."""
    reserved = {'type': 'capacity_block', 'reservation_id': RESERVATION}
    for preprobe, interrupt, partial in ((False, False, False), (False, True, False),
                                        (True, False, False), (True, True, False), (False, False, True)):
        with scenario(reserved) as cloud, ExitStack() as stack:
            cloud.block.update(State='active', AvailableInstanceCount=1,
                StartDate=cloud.now - timedelta(minutes=1), EndDate=cloud.now + timedelta(days=4))
            if partial:
                run.plan.update(deployment='recovery-control',
                    archive_only_at=(cloud.now+timedelta(hours=2)).isoformat(), archival_reserve_seconds=3600)
                cloud.block['EndDate'] = cloud.now+timedelta(hours=4)
            run.configure(SNAPSHOT)
            state = saved_run()
            run.advance(state)
            state.update(phase='failed', stop_pending=False, plan_sha256='a' * 64)
            run.save(state)
            cloud.stack['StackId'] = 'offline-stack'
            cloud.worker.update(State={'Name': 'stopped'},
                CapacityReservationSpecification={'CapacityReservationTarget': {'CapacityReservationId': RESERVATION}},
                Tags=[{'Key': 'aws:cloudformation:stack-name', 'Value': campaign.STACK}])
            cloud.cpu.update(State={'Name': 'stopped'},
                Tags=[{'Key': 'aws:cloudformation:stack-name', 'Value': deploy.CPU}])
            campaign.base['Bucket'] = 'offline-artifacts'
            campaign.state.update(restore_verified=True, prepare_command=str(UUID(int=1)),
                                  install_command=str(UUID(int=2)), bundle='original-source.tar.gz')
            owner = dict(id='failed-probe', handoff='pending', controller=CPU, worker=GPU,
                         stack_id='offline-stack', host_probe_command=str(UUID(int=4)))
            if preprobe:
                state['lifecycle'] = deepcopy(owner)
                run.save(state)
                campaign.state.update(installed=True, controller_install_command=str(UUID(int=3)))
            campaign.save(campaign.state)
            original = {p.name: p.read_bytes() for p in (run.STATE, campaign.STATE)}
            deadline = campaign.state['deadline']
            commands, objects, starts, scripts = {str(UUID(int=1)): 'Success', str(UUID(int=2)): 'Failed'}, {}, [], []
            probe = dict(Status='Failed', StandardOutputContent='',
                         StandardErrorContent='AccessDeniedException: DescribeInstanceInformation denied')
            if preprobe:
                commands.update({str(UUID(int=2)): 'Success', str(UUID(int=3)): 'Success',
                                 str(UUID(int=4)): 'Failed'})

            def invoke(client, operation, params):
                validate_parameters(params, client.meta.service_model.operation_model(operation).input_shape)
                if operation == 'StartInstances':
                    starts.extend(params['InstanceIds'])
                    for host in (cloud.worker, cloud.cpu):
                        if host['InstanceId'] in params['InstanceIds']:
                            host['State']['Name'] = 'running'
                    return {'StartingInstances': []}
                if operation == 'StopInstances':
                    cloud.worker['State']['Name'] = 'stopped'
                if operation == 'SendCommand':
                    assert params['InstanceIds'][0] in (GPU, CPU)
                    script = params['Parameters']['commands'][0]
                    subprocess.run(['bash', '-n'], input=script, text=True, check=True)
                    scripts.append(script)
                    ident = str(UUID(int=len(commands) + 1))
                    commands[ident] = 'Success'
                    return {'Command': {'CommandId': ident}}
                if operation == 'GetCommandInvocation':
                    assert params['InstanceId'] in (GPU, CPU)
                    if preprobe and params['CommandId'] == owner['host_probe_command']:
                        return deepcopy(probe)
                    return {'Status': commands[params['CommandId']], 'StandardOutputContent': '',
                            'StandardErrorContent': 'offline retained installation failure'}
                if operation == 'PutObject':
                    objects[params['Key']] = params['Body']; return {}
                if operation == 'GetObject':
                    return {'Body': BytesIO(objects[params['Key']])}
                return cloud.invoke(client, operation, params)

            stack.enter_context(patch.object(BaseClient, '_make_api_call', invoke))
            stack.enter_context(patch.object(deploy, 'wait_ssm'))
            stack.enter_context(patch.object(campaign, 'bundle', return_value='repaired-source.tar.gz'))
            handoffs = []
            action = lambda: recover_installation(state, run.plan, run.save, lambda s: handoffs.append(deepcopy(s)))
            state['plan'] = {**run.plan, 'thread': 'another-thread'}
            rejected(action, 'frozen plan')
            state['plan'] = run.plan
            state['lifecycle'] = {'id': 'already-owned'}
            rejected(action, 'AWS-owned')
            del state['lifecycle']
            if preprobe:
                state['lifecycle'] = deepcopy(owner)
                for field in ('host_probe_execution', 'handoff_requested_at', 'handoff_command'):
                    state['lifecycle'][field] = 'uncertain-or-adopted'
                    rejected(action, 'AWS-owned')
                    del state['lifecycle'][field]
                for field, invalid in (('Status', 'InProgress'), ('StandardOutputContent', '{"AutomationExecutionId":"unknown"}'),
                                       ('StandardErrorContent', 'another failure')):
                    previous = probe[field]
                    probe[field] = invalid
                    rejected(action, 'confirmed pre-adoption')
                    probe[field] = previous
            cloud.worker['Tags'][0]['Value'] = 'another-deployment'
            rejected(action, 'deployment tag')
            cloud.worker['Tags'][0]['Value'] = campaign.STACK
            with patch('time.time', return_value=datetime.fromisoformat(deadline).replace(tzinfo=timezone.utc).timestamp()):
                rejected(action, 'cutoff has already passed' if partial else 'frozen run admission')
            assert not starts and len(commands) == (4 if preprobe else 2) and not objects
            if interrupt:
                with patch.object(campaign, 'install', side_effect=ReadTimeoutError(endpoint_url='https://ssm.invalid')):
                    try:
                        action()
                    except ReadTimeoutError:
                        pass
                    else:
                        raise AssertionError('Expected uncertain installation')
                count = len(commands)
                rejected(action, 'uncertain installation')
                assert len(commands) == count and not handoffs
                assert cloud.worker['State']['Name'] == cloud.cpu['State']['Name'] == 'stopped'
            else:
                action()
                assert state['phase'] == 'acquired' and len(handoffs) == 1
                assert state['portable_evaluation'] is (not partial)
                assert campaign.state['installed'] and campaign.state['controller_install_command'] in commands
                assert starts == [GPU, CPU] and len(scripts) == 4
                assert 'campaigns/workspaces/' in scripts[1] and "SELECT 1 FROM campaigns" in scripts[1]
            assert campaign.state['deadline'] == deadline and cloud.restores == 1 and len(cloud.creates) == 1
            history = Path(state['installation_recovery']['history'])
            assert all((history / name).read_bytes() == data for name, data in original.items())
            assert state['plan_sha256'] == run.fingerprint(run.plan)
            assert len(objects) == 1 and state['installation_recovery']['evidence'].startswith('s3://offline-artifacts/')
            if preprobe:
                assert state['installation_recovery']['previous_lifecycle'] == owner and 'lifecycle' not in state
                assert json.loads((history / 'evidence.json').read_text())['stages']['host_probe_command'] == probe
    print('Offline installation recovery passed: retained identity, full budgets, evidence readback, confirmed pre-adoption denial and uncertain-install fencing.')



def readiness_recovery():
    """Refreeze only unstarted runs; keep queue claims and tracing identity."""
    import shlex
    from infra.aws.recovery import readiness as recovery
    from infra.aws import lifecycle
    from infra.runtime.evaluation import request as requests
    for mode in ('immediate', 'deferred', 'queue', 'legacy', 'staging'):
        with scenario({'type': 'capacity_block', 'reservation_id': RESERVATION}) as cloud:
            cloud.block.update(State='active', AvailableInstanceCount=1,
                StartDate=cloud.now-timedelta(minutes=1), EndDate=cloud.now+timedelta(days=4))
            run.configure(SNAPSHOT)
            run.advance(saved_run())
            state = saved_run()
            if mode == 'deferred':
                run.plan['evaluation_mode'] = 'deferred'
            if mode == 'queue':
                run.plan['evaluation_queue'] = [{'target': run.plan['target']}]
                state.update(evaluation_entries=[{'claim': {'owner': 'frozen-control'}}],
                             evaluation_inputs_archive={'sha256': 'labelled-control'})
            if mode == 'legacy':
                state.pop('portable_evaluation')
            staging = mode == 'staging'
            claim = {'owner': 'frozen-control'}
            stop = cloud.now.timestamp() + 4200
            failure = {'lifecycle_id': 'failed-control', 'request_id': 'request-control', 'command_id': 'stage-control'}
            evaluation_state = {'completed': {}, 'pending': ['request-control']}
            if staging:
                run.plan['evaluation_queue'] = [{'target': run.plan['target']}]
                state.update(evaluation_entries=[{'claim': claim,
                    'request': {'id': 'request-control', 'science': {}},
                    'request_ref': {'artifact': 's3://offline/jobs/control', 'sha256': 'c'*64}}],
                    evaluation_inputs_archive={'sha256': 'labelled-control'},
                    evaluation_stop_at=stop, evaluation_service_started=True)
            state.update(plan=run.plan, phase='failed', plan_sha256='a'*64, finish_mode='retain',
                recovery_disks_retained=True, controller_stopped=True, readiness_scope='b'*64,
                finalizer_execution='failed-control', acquiring_subnet=campaign.state['subnet_id'],
                lifecycle={'id':'failed-control','stack_id':'offline-stack','controller':CPU,'worker':GPU})
            cloud.stack['StackId'] = 'offline-stack'
            cloud.worker.update(State={'Name':'stopped'},
                CapacityReservationSpecification={'CapacityReservationTarget':{'CapacityReservationId':RESERVATION}})
            cloud.cpu['State'] = {'Name':'stopped'}
            run.save(state)
            receipt = deepcopy(state)
            archive = {'artifact':'s3://offline/jobs/control','sha256':'c'*64,'verified':True}
            scripts, handoffs, provisions = [], [], []
            def invoke(client, operation, params):
                if operation == 'GetAutomationExecution':
                    return {'AutomationExecution':{'AutomationExecutionStatus':'Success'}}
                if operation == 'StartInstances':
                    for host in (cloud.worker, cloud.cpu):
                        if host['InstanceId'] in params['InstanceIds']:
                            host['State']['Name'] = 'running'
                    return {'StartingInstances':[]}
                if operation == 'GetCommandInvocation':
                    script = scripts[-1]
                    if 'staging_recovery_state' in script:
                        prefix, payload = script.split("<<'RECOVERY'\n", 1)
                        assert json.loads(shlex.split(prefix)[-1]) == failure
                        compile(payload.rsplit('\nRECOVERY', 1)[0], '<staging-recovery-control>', 'exec')
                        return {'Status':'Success','StandardOutputContent':json.dumps(evaluation_state)}
                    return {'Status':'Success','StandardOutputContent':json.dumps(archive)}
                return cloud.invoke(client, operation, params)
            def provision(value):
                assert value['portable_evaluation'] and value['tracing_project'] == receipt['tracing_project']
                if mode in ('queue', 'staging'):
                    assert value['evaluation_entries'] == receipt['evaluation_entries']
                    assert value['evaluation_inputs_archive'] == receipt['evaluation_inputs_archive']
                provisions.append(deepcopy(value))
                return {'id':'recovered-control'}
            with patch.object(BaseClient, '_make_api_call', invoke), \
                    patch.object(lifecycle, 'cloud_status', side_effect=lambda state: {'state':deepcopy(receipt)}), \
                    patch.object(lifecycle, 'provision', side_effect=provision), \
                    patch.object(lifecycle, 'verify_archive'), patch.object(campaign, 'verify_worker'), \
                    patch.object(campaign, 'install'), patch.object(campaign, 'await_command'), \
                    patch.object(requests, 'science', return_value={}), \
                    patch.object(requests, 'validate', side_effect=lambda request: request), \
                    patch.object(requests, 'read') as read_archive, \
                    patch.object(requests, 'ownership', return_value=(claim, None)) as ownership, \
                    patch.object(campaign, 'send', side_effect=lambda host, script, timeout: scripts.append(script) or str(UUID(int=len(scripts)))):
                action = lambda: recovery.recover(state, run.plan, run.save, handoffs.append,
                                                   evaluation_staging=staging)
                if staging:
                    rejected(action, 'staging failure receipt')
                    receipt['evaluation_staging_failure'] = failure
                    receipt['evaluation_stop_at'] = cloud.now.timestamp() + 300
                    rejected(action, 'evaluation deadline')
                    receipt['evaluation_stop_at'] = stop
                    read_archive.return_value = b'[]'
                    rejected(action, 'frozen queue archive')
                    read_archive.return_value = requests.encoded(receipt['evaluation_entries'])
                    ownership.return_value = ({'owner': 'someone-else'}, None)
                    rejected(action, 'request ownership changed')
                    ownership.return_value = (claim, None)
                else:
                    for started in ('evaluation_stop_at', 'evaluation_service_started'):
                        receipt[started] = 1
                        rejected(action, 'before native evaluation')
                        receipt.pop(started)
                assert not scripts and not provisions
                action()
                if staging:
                    assert handoffs[0]['evaluation_stop_at'] == stop
                    assert handoffs[0]['readiness_recovery']['evaluation_state'] == evaluation_state
            assert len(provisions) == len(handoffs) == 1 and handoffs[0]['phase'] == 'acquired'
            assert handoffs[0]['portable_evaluation']
            for script in scripts:
                subprocess.run(['bash','-n'],input=script,text=True,check=True)
    print('Offline readiness recovery passed: portable immediate/deferred/queue state, legacy unstarted upgrade, '
          'tracing/claims retained and started evaluation rejection.')


if __name__ == '__main__':
    check()
