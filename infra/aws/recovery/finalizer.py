"""Retry only a timed-out archive finalizer; never start a host or scientific work."""
import hashlib
import json
import time
from datetime import datetime, timezone
from uuid import NAMESPACE_URL, uuid5

from botocore.exceptions import ClientError

from infra.aws import campaign, lifecycle


def validate(receipt, frozen, plan, execution, *, document_version=None):
    owner = frozen['lifecycle']
    identity = ('id', 'owner', 'document', 'document_version', 'role', 'bucket', 'prefix',
                'status_key', 'receipt_key', 'guard', 'stack_id', 'controller', 'worker')
    incomplete = receipt.get('finish_mode') == 'incomplete'
    evaluation = receipt.get('evaluation_result', {})
    scores = evaluation.get('scores', {})
    designs, jobs = scores.get('designs', []), evaluation.get('jobs', {})
    names = ['VerifySubmission', 'VerifyEvaluation', 'VerifyWorkspace', 'VerifyController']
    if incomplete:
        names.remove('VerifyEvaluation')
        cancellation = receipt.get('incomplete', {})
        if (receipt.get('outcome') != 'cancelled_early'
                or evaluation != {'status': 'skipped', 'reason': 'operator_cancelled'}
                or not cancellation.get('reason') or cancellation.get('thread') != plan['thread']
                or not cancellation.get('quiesced')):
            raise ValueError('Require quiesced cancellation and explicitly skipped evaluation')
    elif (scores.get('status') != 'complete' or scores.get('missing_predictions')
            or scores.get('missing_submission_slots') != 0
            or len(designs) != plan['num_designs'] or not all(d.get('valid') for d in designs)
            or len(jobs) != plan['num_designs'] * 15
            or not all(j.get('state') == 'succeeded' for j in jobs.values())):
        raise ValueError('Require complete scoring for full-run recovery')
    failed = [s for s in execution.get('StepExecutions', []) if s['StepStatus'] == 'Failed']
    if (receipt['plan'] != plan or frozen['plan'] != plan
            or receipt['plan_sha256'] != frozen['plan_sha256']
            or any(receipt['lifecycle'].get(k) != owner.get(k) for k in identity)
            or receipt['phase'] != 'failed' or receipt.get('finish_mode') not in ('cleanup', 'incomplete')
            or not receipt.get('controller_stopped') or not receipt.get('recovery_disks_retained')
            or execution['AutomationExecutionStatus'] != 'Failed'
            or execution['DocumentName'] != owner['document']
            or execution['DocumentVersion'] != (document_version or owner['document_version'])
            or len(failed) != 1 or failed[0]['StepName'] not in names + ['Verify', 'VerifyWorkspace2', 'VerifyWorkspace3']
            or 'timed out after 600' not in failed[0].get('FailureMessage', '')):
        raise ValueError('Require the exact retained ten-minute archive verification failure')
    expected = [receipt['design_result']['archive'], receipt['workspace_archive'], receipt['controller_archive']]
    if not incomplete:
        expected.insert(1, evaluation['archive'])
    if receipt.get('verified_archives') != expected or (incomplete and len({a['artifact'] for a in expected}) != 3):
        raise ValueError('Recovery must retain every exact distinct archive')


def recover(frozen, plan):
    if not frozen or not frozen.get('lifecycle'):
        raise ValueError('Finalizer recovery requires a frozen AWS-owned run')
    receipt = lifecycle.cloud_status(frozen)['state']
    if receipt['phase'] == 'finished' and receipt.get('cleanup_verified'):
        print('Final cleanup already verified'); return
    if receipt.get('portable_evaluation') and receipt.get('finish_mode') in ('deferred', 'evaluations'):
        return recover_portable(frozen, receipt, plan)
    owner = frozen['lifecycle']
    s3, ssm, ec2 = [campaign.infra.aws(n) for n in ('s3', 'ssm', 'ec2')]
    path = campaign.STATE.parent / ('finalizer-recovery-' + owner['id'] + '.json')
    journal = json.loads(path.read_text()) if path.exists() else {}
    segmented = False
    expected_version = receipt.get('incomplete_finalizer', {}).get('document_version', owner['document_version'])
    if journal.get('execution'):
        execution = ssm.get_automation_execution(AutomationExecutionId=journal['execution'])['AutomationExecution']
        if execution['AutomationExecutionStatus'] != 'Failed':
            print(json.dumps({'execution': journal['execution'], 'status': execution['AutomationExecutionStatus']}))
            return
        if receipt.get('finalizer_execution') != journal['execution']:
            raise ValueError('Latest retained receipt does not match the saved failed recovery')
        expected_version = journal['document_version']
        validate(receipt, frozen, plan, execution, document_version=expected_version)
        previous_document = json.loads(ssm.get_document(Name=owner['document'],
            DocumentVersion=expected_version)['Content'])
        if hashlib.sha256(json.dumps(previous_document, sort_keys=True).encode()).hexdigest() != journal['document_sha256']:
            raise ValueError('Saved prior recovery document changed')
        segmented = True
        path = path.with_name('finalizer-recovery-' + owner['id'] + '-segmented.json')
        journal = json.loads(path.read_text()) if path.exists() else {}
        if journal.get('execution'):
            execution = ssm.get_automation_execution(AutomationExecutionId=journal['execution'])['AutomationExecution']
            print(json.dumps({'execution': journal['execution'], 'status': execution['AutomationExecutionStatus']}))
            return
    original = ssm.get_automation_execution(AutomationExecutionId=receipt['finalizer_execution'])['AutomationExecution']
    validate(receipt, frozen, plan, original, document_version=expected_version)
    hosts = {i['InstanceId']: i['State']['Name'] for r in ec2.describe_instances(
        InstanceIds=[owner['controller'], owner['worker']])['Reservations'] for i in r['Instances']}
    if set(hosts) != {owner['controller'], owner['worker']} or set(hosts.values()) != {'stopped'}:
        raise ValueError('Both retained hosts must remain stopped')
    if (campaign.infra.stack(campaign.STACK)['StackId'] != owner['stack_id']
            or campaign.base['ControllerInstanceId'] != owner['controller']
            or campaign.state['outputs']['InstanceId'] != owner['worker']):
        raise ValueError('Recovery resources differ from the frozen owner')
    deadline = datetime.fromisoformat(campaign.state['deadline']).replace(tzinfo=timezone.utc).timestamp()
    if time.time() + 3600 >= deadline:
        raise ValueError('Original infrastructure deadline cannot fit finalizer recovery')
    data = (json.dumps(receipt, indent=2) + '\n').encode()
    digest = hashlib.sha256(data).hexdigest()
    failed_key = owner['prefix'] + '/finalizer-failed-' + digest + '.json'
    folder = path.parent / 'history' / ('finalizer-failed-' + owner['id'] +
                                      ('-' + receipt['finalizer_execution'] if segmented else ''))
    folder.mkdir(parents=True, exist_ok=True)
    saved = folder / 'receipt.json'
    if saved.exists() and saved.read_bytes() != data:
        raise ValueError('Preserved failed receipt changed')
    saved.write_bytes(data)
    try:
        s3.put_object(Bucket=owner['bucket'], Key=failed_key, Body=data, IfNoneMatch='*')
    except ClientError as exc:
        if exc.response['Error']['Code'] not in ('PreconditionFailed', '412'): raise
    if s3.get_object(Bucket=owner['bucket'], Key=failed_key)['Body'].read() != data:
        raise ValueError('Failed receipt preservation readback mismatch')
    mode = receipt['finish_mode']
    manifest = owner['prefix'] + '/finish-' + mode + '.json'
    state = json.loads(s3.get_object(Bucket=owner['bucket'], Key=manifest)['Body'].read())
    if (state['lifecycle'] != receipt['lifecycle'] or state['finish_mode'] != mode
            or state['verified_archives'] != receipt['verified_archives']):
        raise ValueError('Original immutable cleanup manifest changed')
    old = json.loads(ssm.get_document(Name=owner['document'],
                                     DocumentVersion=expected_version)['Content'])
    if receipt.get('incomplete_finalizer') and expected_version == receipt['incomplete_finalizer']['document_version']:
        if hashlib.sha256(json.dumps(old).encode()).hexdigest() != receipt['incomplete_finalizer']['document_sha256']:
            raise ValueError('Pinned incomplete finalizer document changed')
    failed_step = next(s['StepName'] for s in original['StepExecutions'] if s['StepStatus'] == 'Failed')
    fixed = next(s for s in old['mainSteps'] if s['name'] == failed_step)['inputs']['InputPayload']
    names = ['VerifySubmission', 'VerifyEvaluation', 'VerifyWorkspace', 'VerifyController']
    if mode == 'incomplete': names.remove('VerifyEvaluation')
    name = 'VerifyWorkspace' if failed_step in ('VerifyWorkspace2', 'VerifyWorkspace3') else failed_step
    if failed_step != 'Verify' and fixed.get('archive_index') != names.index(name):
        raise ValueError('Pinned archive verification index changed')
    if 'archive_segment' in fixed:
        segment = {'VerifyWorkspace': 0, 'VerifyWorkspace2': 1, 'VerifyWorkspace3': 2}.get(failed_step)
        if fixed['archive_segment'] != segment or segment is None:
            raise ValueError('Pinned archive verification segment changed')
    fixed = {k: v for k, v in fixed.items() if k not in (
        'manifest', 'execution', 'archive_index', 'archive_segment', 'checkpoint')}
    expected = dict(id=owner['id'], thread=plan['thread'], bucket=owner['bucket'],
        prefix=owner['prefix'], worker=owner['worker'], controller=owner['controller'],
        stack=owner['stack_id'], volume=campaign.state['outputs']['ModelVolumeId'], guard=owner['guard'])
    if fixed != expected or old['assumeRole'] != owner['role']:
        raise ValueError('Original finalizer scope changed')
    content = lifecycle.document(fixed, owner['role'], incomplete=mode == 'incomplete', segmented=segmented)
    recovery = dict(original_execution=receipt['finalizer_execution'], failed_receipt_key=failed_key,
                    scientific_restart=False, verification=('Full SHA256 readbacks; workspace continues across three bounded steps'
                        if segmented else 'Full SHA256 readbacks with bounded parallel ranges'))
    for step in content['mainSteps']:
        if step['name'] in ('Success', 'Failure'):
            step['inputs']['InputPayload']['recovery'] = recovery
    if len(json.dumps(content).encode()) > 65536:
        raise ValueError('Recovery document exceeds the AWS document size limit')
    content_hash = hashlib.sha256(json.dumps(content, sort_keys=True).encode()).hexdigest()
    if journal and journal['document_sha256'] != content_hash:
        raise ValueError('Saved recovery document cannot change')
    journal.update(recovery, document_sha256=content_hash, deadline=deadline)

    def save():
        temporary = path.with_suffix('.tmp')
        temporary.write_text(json.dumps(journal, indent=2) + '\n'); temporary.replace(path)

    save()
    latest = ssm.get_document(Name=owner['document'], DocumentVersion='$LATEST')
    if json.loads(latest['Content']) == content:
        version = latest['DocumentVersion']
    else:
        if latest['DocumentVersion'] != expected_version:
            raise ValueError('Another finalizer document version exists; inspect before changing it')
        version = ssm.update_document(Name=owner['document'], DocumentVersion='$LATEST',
            DocumentFormat='JSON', Content=json.dumps(content))['DocumentDescription']['DocumentVersion']
    journal['document_version'] = version; save()
    readback = json.loads(ssm.get_document(Name=owner['document'], DocumentVersion=version)['Content'])
    if readback != content: raise ValueError('Recovery document readback mismatch')
    journal['start_requested'] = time.time(); save()
    result = ssm.start_automation_execution(DocumentName=owner['document'], DocumentVersion=version,
        Parameters={'Manifest': [manifest]},
        ClientToken=str(uuid5(NAMESPACE_URL, owner['id'] +
            ('-segmented-finalizer-recovery' if segmented else '-per-archive-finalizer-recovery'))))
    journal['execution'] = result['AutomationExecutionId']; save()
    print(json.dumps({'execution': journal['execution'], 'document_version': version,
                      'hosts_restarted': False, 'journal': str(path)}))


def recover_portable(frozen, receipt, plan):
    """Retry the original bounded archive loop; never restart an evaluator or host."""
    owner = frozen['lifecycle']
    s3, ssm, ec2 = [campaign.infra.aws(n) for n in ('s3', 'ssm', 'ec2')]
    path = campaign.STATE.parent / ('portable-finalizer-recovery-' + owner['id'] + '.json')
    journal = json.loads(path.read_text()) if path.exists() else {}
    if journal.get('execution'):
        result = ssm.get_automation_execution(AutomationExecutionId=journal['execution'])['AutomationExecution']
        print(json.dumps({'execution': journal['execution'], 'status': result['AutomationExecutionStatus'],
                          'hosts_restarted': False}))
        return
    original = ssm.get_automation_execution(AutomationExecutionId=receipt['finalizer_execution'])['AutomationExecution']
    failed = [step for step in original.get('StepExecutions', []) if step['StepStatus'] in ('Failed', 'TimedOut')]
    if (receipt['plan'] != plan or frozen['plan'] != plan or receipt['plan_sha256'] != frozen['plan_sha256']
            or any(receipt['lifecycle'].get(k) != owner.get(k) for k in
                   ('id', 'document', 'document_version', 'role', 'bucket', 'prefix', 'stack_id', 'controller', 'worker'))
            or receipt['phase'] != 'failed'
            or not receipt.get('controller_stopped') or not receipt.get('recovery_disks_retained')
            or original['AutomationExecutionStatus'] not in ('Failed', 'TimedOut')
            or original['DocumentName'] != owner['document'] or original['DocumentVersion'] != owner['document_version']
            or not failed or any(not step['StepName'].startswith('Verify') for step in failed)):
        raise ValueError('Portable recovery requires the exact retained archive-verification failure')
    hosts = {item['InstanceId']: item['State']['Name'] for reservation in ec2.describe_instances(
        InstanceIds=[owner['controller'], owner['worker']])['Reservations'] for item in reservation['Instances']}
    if hosts != {owner['controller']: 'stopped', owner['worker']: 'stopped'}:
        raise ValueError('Both original hosts must remain stopped')
    if (campaign.infra.stack(campaign.STACK)['StackId'] != owner['stack_id']
            or campaign.state['outputs']['InstanceId'] != owner['worker']
            or campaign.base['ControllerInstanceId'] != owner['controller']):
        raise ValueError('Recovery resources changed')
    deadline = datetime.fromisoformat(campaign.state['deadline']).replace(tzinfo=timezone.utc).timestamp()
    if time.time() + 3600 >= deadline:
        raise ValueError('Original infrastructure guard cannot fit finalizer recovery')
    manifest = owner['prefix'] + '/finish-' + receipt['finish_mode'] + '.json'
    with s3.get_object(Bucket=owner['bucket'], Key=manifest)['Body'] as body:
        saved = json.loads(body.read())
    if (saved['lifecycle'] != receipt['lifecycle'] or saved['verified_archives'] != receipt['verified_archives']
            or saved['finish_mode'] != receipt['finish_mode']):
        raise ValueError('Pinned finalization inputs changed')
    document = json.loads(ssm.get_document(Name=owner['document'], DocumentVersion=owner['document_version'])['Content'])
    probe = next(step for step in document['mainSteps'] if step['name'] == 'Probe')['inputs']['InputPayload']
    if (document['assumeRole'] != owner['role'] or any(probe.get(k) != v for k, v in {
            'id': owner['id'], 'thread': plan['thread'], 'worker': owner['worker'], 'controller': owner['controller'],
            'stack': owner['stack_id'], 'bucket': owner['bucket']}.items())):
        raise ValueError('Pinned finalizer scope changed')
    from infra.runtime.evaluation.request import put, encoded
    evidence = put(s3, owner['bucket'], owner['prefix'] + '/failed-verification', encoded(receipt))
    journal.update(original_execution=receipt['finalizer_execution'], evidence=evidence, scientific_restart=False,
                   document_version=owner['document_version'])
    temporary = path.with_suffix('.tmp')
    temporary.write_bytes(encoded(journal)); temporary.replace(path)
    result = ssm.start_automation_execution(DocumentName=owner['document'], DocumentVersion=owner['document_version'],
        Parameters={'Manifest': [manifest]}, ClientToken=str(uuid5(NAMESPACE_URL, owner['id'] + '-portable-finalizer-recovery')))
    journal['execution'] = result['AutomationExecutionId']
    temporary.write_bytes(encoded(journal)); temporary.replace(path)
    print(json.dumps({'execution': journal['execution'], 'hosts_restarted': False, 'journal': str(path)}))
