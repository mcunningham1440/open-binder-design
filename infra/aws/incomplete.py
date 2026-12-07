"""Archive an AWS-owned design search early, with no evaluation or acquisition.

The canonical runner invokes this under the original deployment lock. A separate
journal preserves the frozen run, every SSM request and the scoped finalizer version.
"""
from datetime import datetime, timezone
import fcntl
import hashlib
import json
from pathlib import Path
import re
import time
from uuid import NAMESPACE_URL, uuid5

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from infra.aws import campaign, lifecycle

IDENTITY = ('id', 'owner', 'document', 'document_version', 'role', 'bucket', 'prefix',
            'status_key', 'receipt_key', 'guard', 'stack_id', 'controller', 'worker')

def encode(value):
    return (json.dumps(value, sort_keys=True, indent=2) + '\n').encode()


def immutable(s3, bucket, key, data):
    try:
        s3.put_object(Bucket=bucket, Key=key, Body=data, IfNoneMatch='*')
    except ClientError as exc:
        if exc.response['Error']['Code'] not in ('PreconditionFailed', '412'):
            raise
    with s3.get_object(Bucket=bucket, Key=key)['Body'] as body:
        if body.read() != data:
            raise ValueError('Immutable teardown evidence changed: ' + key)


def validate(frozen, live, acquisition, thread):
    owner, plan = frozen['lifecycle'], frozen['plan']
    if (thread != plan['thread'] or not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', thread)
            or owner.get('owner') != 'aws' or owner.get('handoff') != 'active'
            or live['plan'] != plan or live['plan_sha256'] != frozen['plan_sha256']
            or any(live['lifecycle'].get(k) != owner.get(k) for k in IDENTITY)
            or acquisition['account'] != plan['account'] or acquisition['region'] != plan['region']
            or acquisition.get('deployment', '') != plan.get('deployment', '')
            or acquisition['outputs']['InstanceId'] != owner['worker']
            or acquisition['gpu_source'] != plan['gpu_source']
            or owner['worker'] == owner['controller']):
        raise ValueError('Early teardown must retain the exact frozen deployment, thread and resources')


def fixed_scope(owner, plan, acquisition):
    return dict(id=owner['id'], thread=plan['thread'], bucket=owner['bucket'], prefix=owner['prefix'],
                worker=owner['worker'], controller=owner['controller'], stack=owner['stack_id'],
                volume=acquisition['outputs']['ModelVolumeId'], guard=owner['guard'])


def inspect_scope(owner, plan, acquisition, ssm):
    infra = campaign.infra
    base = infra.stack(infra.stack_name('base', plan))
    cpu = infra.stack(infra.stack_name('controller', plan))
    worker = infra.stack(infra.stack_name('campaign', plan))
    outputs = lambda stack: {v['OutputKey']: v['OutputValue'] for v in stack['Outputs']}
    if (outputs(base)['Bucket'] != owner['bucket'] or outputs(cpu)['InstanceId'] != owner['controller']
            or worker['StackId'] != owner['stack_id']
            or outputs(worker) != acquisition['outputs'] or worker['StackStatus'] != 'CREATE_COMPLETE'):
        raise ValueError('Live CloudFormation resources differ from the frozen deployment')
    hosts = [i for r in infra.aws('ec2').describe_instances(
        InstanceIds=[owner['controller'], owner['worker']])['Reservations'] for i in r['Instances']]
    if ({i['InstanceId'] for i in hosts} != {owner['controller'], owner['worker']}
            or any(i['State']['Name'] != 'running' for i in hosts)):
        raise ValueError('Early archival requires both existing hosts running; never starts hosts')
    volume = infra.aws('ec2').describe_volumes(VolumeIds=[acquisition['outputs']['ModelVolumeId']])['Volumes'][0]
    if ([a['InstanceId'] for a in volume['Attachments']] != [owner['worker']]
            or volume['State'] != 'in-use'):
        raise ValueError('Workspace disk is not attached exclusively to the selected worker')
    old = json.loads(ssm.get_document(Name=owner['document'], DocumentVersion=owner['document_version'])['Content'])
    payloads = [s['inputs']['InputPayload'] for s in old['mainSteps'] if s['action'] == 'aws:executeScript']
    expected = fixed_scope(owner, plan, acquisition)
    if old['assumeRole'] != owner['role'] or not payloads or any(
            any(p.get(k) != v for k, v in expected.items()) for p in payloads):
        raise ValueError('Pinned finalizer resource scope differs from the selected deployment')
    return expected


def execute(folder, thread, reason, *, inspect=False):
    folder = Path(folder).resolve()
    if not reason.strip() or len(reason) > 2000:
        raise ValueError('A concise cancellation reason is required')
    with (folder / 'shakeout.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        frozen = json.loads((folder / 'shakeout.json').read_text())
        acquisition = json.loads((folder / 'campaign.json').read_text())
        owner, plan = frozen['lifecycle'], frozen['plan']
        # Select from original records, never the invoking checkout's experiment config.
        campaign.infra.REGION = plan['region']
        campaign.infra.SESSION = boto3.Session(region_name=plan['region'])
        if campaign.infra.aws('sts').get_caller_identity()['Account'] != plan['account']:
            raise ValueError('Wrong AWS account')
        campaign.base = {'Bucket': owner['bucket']}
        s3, ssm = campaign.infra.aws('s3'), campaign.infra.aws('ssm')
        live = lifecycle.cloud_status(frozen)['state']
        validate(frozen, live, acquisition, thread)
        path = folder / ('incomplete-' + owner['id'] + '.json')
        journal = json.loads(path.read_text()) if path.exists() else {}
        if journal and (journal['reason'] != reason or journal['thread'] != thread):
            raise ValueError('Saved teardown thread/reason cannot change')
        if live.get('cleanup_verified') and live.get('controller_stopped'):
            print(json.dumps({'phase': live['phase'], 'outcome': live.get('outcome'),
                              'receipt': owner['receipt_key'], 'cleanup_verified': True})); return True
        if inspect:
            if live['phase'] != 'finalizing':
                inspect_scope(owner, plan, acquisition, ssm)
            print(json.dumps({'phase': live['phase'], 'thread': thread, 'deployment': plan.get('deployment'),
                'owner': owner, 'journal': journal, 'mutations': False}, indent=2)); return True
        if journal.get('execution') or journal.get('retention'):
            execution = journal.get('execution') or journal['retention']['finalizer_execution']
            result = ssm.get_automation_execution(AutomationExecutionId=execution)['AutomationExecution']
            print(json.dumps({'execution': execution, 'status': result['AutomationExecutionStatus'],
                              'phase': live['phase'], 'journal': str(path)}))
            if (result['AutomationExecutionStatus'] in ('Failed', 'TimedOut', 'Cancelled')
                    or (journal.get('retention') and result['AutomationExecutionStatus'] == 'Success')):
                raise RuntimeError('Teardown retained recovery resources; inspect ' + str(path))
            return False
        expected = inspect_scope(owner, plan, acquisition, ssm)
        deadline = datetime.fromisoformat(acquisition['deadline']).replace(tzinfo=timezone.utc).timestamp()
        if not journal and (live['phase'] != 'search' or live.get('evaluation_result') or live.get('finalizer_execution')):
            raise ValueError('Only an active design search without evaluation/finalization can be cancelled')
        if time.time() + 7200 >= deadline:
            raise ValueError('Original infrastructure deadline needs two hours of archival headroom')
        source = (campaign.ROOT / 'infra/runtime/incomplete.py').read_bytes()
        source_hash = hashlib.sha256(source).hexdigest()
        if journal and journal['source_sha256'] != source_hash:
            raise ValueError('In-flight teardown helper changed; retain the original helper')

        def save():
            temp = path.with_suffix('.tmp'); temp.write_bytes(encode(journal)); temp.replace(path)

        if not journal:
            journal.update(thread=thread, reason=reason, requested_at=time.time(), source_sha256=source_hash,
                           original_state=live, deadline=deadline, stages={})
            save()
        prefix = owner['prefix'] + '/incomplete/'
        immutable(s3, owner['bucket'], prefix + 'before.json', encode(journal['original_state']))
        source_key = prefix + 'helper-' + source_hash + '.py'
        immutable(s3, owner['bucket'], source_key, source)
        settings = dict(owner=owner, plan=plan, plan_sha256=frozen['plan_sha256'], thread=thread,
                        reason=reason, requested_at=journal['requested_at'], deadline=deadline)
        for stage in ('stop', 'worker', 'controller'):
            saved = journal['stages'].setdefault(stage, {})
            if not saved.get('result'):
                if saved.get('command'):
                    result = ssm.get_command_invocation(CommandId=saved['command'],
                        InstanceId=owner['worker' if stage == 'worker' else 'controller'])
                    saved['status'] = result['Status']; save()
                    if result['Status'] in ('Pending', 'InProgress', 'Delayed'):
                        print(json.dumps({'stage': stage, 'command': saved['command'], 'status': result['Status']})); return
                    if result['Status'] != 'Success':
                        saved['error'] = result.get('StandardErrorContent', '')[-3000:]; save()
                        retained = dict(journal['original_state'])
                        retained['last_error'] = 'Early archival failed at ' + stage + '; recovery disks retained'
                        lifecycle.request_finish(retained, 'retain')
                        journal['retention'] = retained; save()
                        raise RuntimeError('Early archival failed; requested stop and disk retention. Inspect ' + str(path))
                    saved['result'] = json.loads(s3.get_object(Bucket=owner['bucket'],
                        Key=prefix + stage + '.json')['Body'].read()); save()
                else:
                    if saved.get('requested_at'):
                        raise ValueError('Uncertain SSM submission; inspect saved request before continuing')
                    request = encode(settings)
                    request_hash = hashlib.sha256(request).hexdigest()
                    request_key = prefix + stage + '-' + request_hash + '.json'
                    immutable(s3, owner['bucket'], request_key, request)
                    python = '/opt/open-binder-design/' + ('service-venv' if stage == 'worker' else 'venv') + '/bin/python'
                    script = "cd /opt/open-binder-design/project\nPYTHONPATH=. " + python + " - <<'EARLY_ARCHIVE'\n" + f'''
import boto3,hashlib,json
s3=boto3.client('s3',region_name={plan['region']!r})
source=s3.get_object(Bucket={owner['bucket']!r},Key={source_key!r})['Body'].read()
request=s3.get_object(Bucket={owner['bucket']!r},Key={request_key!r})['Body'].read()
if hashlib.sha256(source).hexdigest()!={source_hash!r} or hashlib.sha256(request).hexdigest()!={request_hash!r}:
    raise ValueError('Teardown payload checksum mismatch')
ns={{'__name__':'incomplete_archive'}}
exec(compile(source,'incomplete_archive','exec'),ns)
ns['main'](json.loads(request),{stage!r})
EARLY_ARCHIVE
'''
                    instance = owner['worker' if stage == 'worker' else 'controller']
                    campaign.infra.wait_ssm(instance)
                    saved.update(requested_at=time.time(), instance=instance, request_key=request_key,
                                 script_sha256=hashlib.sha256(script.encode()).hexdigest()); save()
                    # SendCommand has no idempotency token. Never transport-retry an uncertain send.
                    dispatch = campaign.infra.SESSION.client('ssm', config=Config(
                        connect_timeout=10, read_timeout=30, retries={'max_attempts': 0}))
                    response = dispatch.send_command(InstanceIds=[instance], DocumentName='AWS-RunShellScript',
                        Parameters={'commands':["set -eu\n" + script], 'executionTimeout':[str(7200 if stage == 'worker' else 3600)]},
                        OutputS3BucketName=owner['bucket'], OutputS3KeyPrefix=prefix + 'commands',
                        Comment='archive-incomplete ' + owner['id'] + ' ' + stage)
                    saved['command'] = response['Command']['CommandId']; save()
                    print(json.dumps({'stage': stage, 'command': saved['command'], 'journal': str(path)})); return
            if stage == 'stop':
                settings['stopped'] = saved['result']
            elif stage == 'worker':
                settings['worker'] = saved['result']
        finish(journal, owner, expected, s3, ssm, save)


def finish(journal, owner, expected, s3, ssm, save):
    content = lifecycle.document(expected, owner['role'], incomplete=True)
    data = json.dumps(content)
    if len(data.encode()) > 65536:
        raise ValueError('Finalizer document exceeds AWS size limit')
    digest = hashlib.sha256(data.encode()).hexdigest()
    if journal.get('document_sha256', digest) != digest:
        raise ValueError('Saved incomplete finalizer changed')
    journal['document_sha256'] = digest; save()
    latest = ssm.get_document(Name=owner['document'], DocumentVersion='$LATEST')
    if json.loads(latest['Content']) == content:
        version = latest['DocumentVersion']
    else:
        if latest['DocumentVersion'] != owner['document_version']:
            raise ValueError('Another document version exists; do not replace it')
        version = ssm.update_document(Name=owner['document'], DocumentVersion='$LATEST',
            DocumentFormat='JSON', Content=data)['DocumentDescription']['DocumentVersion']
    journal['document_version'] = version; save()
    if json.loads(ssm.get_document(Name=owner['document'], DocumentVersion=version)['Content']) != content:
        raise ValueError('New finalizer version readback mismatch')
    state = json.loads(json.dumps(journal['stages']['controller']['result']))
    state.update(finish_mode='incomplete', phase='finalizing', incomplete_finalizer={
        'document_version': version, 'document_sha256': digest, 'helper_sha256': journal['source_sha256']})
    state['verified_archives'] = [state['design_result']['archive'], state['workspace_archive'], state['controller_archive']]
    if not all(a.get('verified') for a in state['verified_archives']):
        raise ValueError('Every final archive needs host checksum readback before finalization')
    manifest = owner['prefix'] + '/finish-incomplete.json'
    immutable(s3, owner['bucket'], manifest, encode(state))
    journal['start_requested_at'] = time.time(); save()
    response = ssm.start_automation_execution(DocumentName=owner['document'], DocumentVersion=version,
        Parameters={'Manifest': [manifest]}, ClientToken=str(uuid5(NAMESPACE_URL, owner['id'] + '-incomplete')))
    journal['execution'] = response['AutomationExecutionId']; save()
    state['finalizer_execution'] = journal['execution']
    lifecycle.publish(state)
    print(json.dumps({'phase': 'finalizing', 'execution': journal['execution'],
                      'archives': state['verified_archives'], 'evaluation': 'skipped'}))
