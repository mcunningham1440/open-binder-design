"""Recover uploaded final archives after a scored run retained its disks.

Only infra/run.py invokes this operator path. It never restarts the GPU or science.
The retained controller and pinned finalizer finish independently of the operator.
"""
from datetime import datetime, timezone
import hashlib
import json
import re
import time
from urllib.parse import urlparse

from botocore.exceptions import ClientError

from infra.aws import campaign, lifecycle


def validate(receipt, frozen, plan):
    identity = ('id', 'owner', 'document', 'document_version', 'role', 'bucket', 'prefix',
                'status_key', 'receipt_key', 'guard', 'stack_id', 'controller', 'worker')
    if (not frozen or receipt['plan'] != plan or frozen['plan'] != plan
            or receipt['plan_sha256'] != frozen['plan_sha256']
            or any(receipt['lifecycle'].get(k) != frozen['lifecycle'].get(k) for k in identity)):
        raise ValueError('Archive recovery must retain the frozen plan and AWS owner')
    scores = receipt.get('evaluation_result', {}).get('scores', {})
    designs = scores.get('designs', [])
    jobs = receipt.get('evaluation_result', {}).get('jobs', {})
    if (receipt['phase'] != 'failed' or receipt.get('finish_mode') != 'retain'
            or not receipt.get('controller_stopped') or not receipt.get('recovery_disks_retained')
            or scores.get('status') != 'complete' or scores.get('missing_predictions')
            or scores.get('missing_submission_slots') != 0
            or len(designs) != plan['num_designs'] or not all(d.get('valid') for d in designs)
            or len(jobs) != plan['num_designs'] * 15
            or not all(j.get('state') == 'succeeded' for j in jobs.values())):
        raise ValueError('Archive recovery requires complete scoring and independently retained disks')


def script(bucket, receipt_key, workspace, deadline):
    # Run existing, frozen host code. No source installation or scientific continuation.
    payload = json.dumps(dict(bucket=bucket, receipt_key=receipt_key,
                              workspace=workspace, deadline=deadline))
    return '''trap 'shutdown -h now' ERR
systemctl stop open-binder-design-lifecycle open-binder-design-archive.timer open-binder-design-archive.service
systemctl stop 'open-binder-design-campaign@*' 'open-binder-design-evaluation@*'
cd /opt/open-binder-design/project
/opt/open-binder-design/venv/bin/python - <<'RECOVER'
import json,time,boto3
from infra.aws import campaign,lifecycle
from infra.runtime.archive import archive
from infra.inputs.config import load_plan
settings=json.loads(''' + repr(payload) + ''')
plan=load_plan()
campaign.base,campaign.state=campaign.initialize(plan['region'], plan=plan)
s3=campaign.infra.aws('s3')
state=json.loads(s3.get_object(Bucket=settings['bucket'],Key=settings['receipt_key'])['Body'].read())
assert state['plan']==plan and state['evaluation_result']['scores']['status']=='complete'
assert time.time()+1200 < settings['deadline']
lifecycle.verify_archive(settings['workspace'])
print('Existing workspace archive checksum/readback verified',flush=True)
controller=archive(controller=True,verify=True)
print('Retained controller archive checksum/readback verified',flush=True)
original_error=state.pop('last_error',None)
for key in ('finalizer_execution','finalizer_errors','failure_at','stop_pending','finish_mode',
            'controller_stopped','cleanup_verified','recovery_disks_retained'):
    state.pop(key,None)
state.update(workspace_archive={**settings['workspace'],'verified':True},controller_archive=controller,
             archive_recovery={'failed_receipt_key':settings['receipt_key'],
                               'original_error':original_error,'scientific_restart':False})
assert time.time()+600 < settings['deadline']
lifecycle.request_finish(state,'cleanup')
lifecycle.publish(state)
print(json.dumps({'phase':state['phase'],'finalizer_execution':state['finalizer_execution'],
                  'workspace_archive':state['workspace_archive'],'controller_archive':controller}),flush=True)
RECOVER
'''


def recover(frozen, plan, artifact, command):
    if not frozen or not artifact or not command:
        raise ValueError('recover-archives requires --workspace-archive and --archive-command')
    receipt = lifecycle.cloud_status(frozen)['state']
    if receipt['phase'] == 'finished' and receipt.get('cleanup_verified'):
        print('Archives and cleanup already independently verified'); return
    validate(receipt, frozen, plan)
    owner = receipt['lifecycle']
    cpu, worker = owner['controller'], owner['worker']
    ec2, s3, ssm = [campaign.infra.aws(n) for n in ('ec2', 's3', 'ssm')]
    execution = ssm.get_automation_execution(AutomationExecutionId=receipt['finalizer_execution'])['AutomationExecution']
    if execution['AutomationExecutionStatus'] != 'Success':
        raise ValueError('Retention finalizer must finish before archive recovery')
    if (campaign.infra.stack(campaign.STACK)['StackId'] != owner['stack_id']
            or campaign.base['ControllerInstanceId'] != cpu
            or campaign.state['outputs']['InstanceId'] != worker):
        raise ValueError('Archive recovery resources differ from the frozen owner')
    prior = ssm.get_command_invocation(CommandId=command, InstanceId=worker)
    location = urlparse(artifact)
    match = re.fullmatch(r'jobs/campaign-backups/workspace/\d+-([a-f0-9]{64})\.tar\.gz', location.path.lstrip('/'))
    if (prior['Status'] != 'TimedOut' or location.scheme != 's3'
            or location.netloc != owner['bucket'] or not match):
        raise ValueError('Require the uploaded workspace object from the timed-out final command')
    obj = s3.head_object(Bucket=owner['bucket'], Key=location.path.lstrip('/'))
    start, end = [datetime.fromisoformat(prior[k].replace('Z', '+00:00'))
                  for k in ('ExecutionStartDateTime', 'ExecutionEndDateTime')]
    if not start < obj['LastModified'] < end or not obj['ContentLength']:
        raise ValueError('Workspace upload must have completed during the original archive command')
    workspace = dict(artifact=artifact, sha256=match[1])
    deadline = datetime.fromisoformat(campaign.state['deadline']).replace(tzinfo=timezone.utc).timestamp()
    if time.time() + 3600 >= deadline:
        raise ValueError('Original infrastructure deadline cannot fit bounded archive recovery')
    path = campaign.STATE.parent / ('archive-recovery-' + owner['id'] + '.json')
    journal = json.loads(path.read_text()) if path.exists() else {}

    def save():
        temp = path.with_suffix('.tmp')
        temp.write_text(json.dumps(journal, indent=2) + '\n'); temp.replace(path)

    if journal:
        if journal['workspace'] != workspace or journal['archive_command'] != command:
            raise ValueError('The saved recovery cannot change archives or original command')
        if journal.get('command'):
            result = ssm.get_command_invocation(CommandId=journal['command'], InstanceId=cpu)
            print(json.dumps({'command': journal['command'], 'status': result['Status'],
                              'output': result.get('StandardOutputContent', '')[-4000:]})); return
        if journal.get('command_requested'):
            raise ValueError('Uncertain recovery SSM request; inspect before replay')
    hosts = {i['InstanceId']: i['State']['Name'] for r in ec2.describe_instances(
        InstanceIds=[cpu, worker])['Reservations'] for i in r['Instances']}
    if hosts[worker] != 'stopped' or (not journal and hosts[cpu] != 'stopped'):
        raise ValueError('Retained GPU must stay stopped; initial recovery also requires stopped controller')
    if not journal:
        data = (json.dumps(receipt, indent=2) + '\n').encode()
        history = campaign.STATE.parent / 'history' / ('archive-failed-' + owner['id'])
        history.mkdir(parents=True, exist_ok=True)
        target = history / 'receipt.json'
        if target.exists() and target.read_bytes() != data:
            raise ValueError('Preserved failed receipt changed')
        target.write_bytes(data)
        key = owner['prefix'] + '/archive-recovery-failed-' + hashlib.sha256(data).hexdigest() + '.json'
        try:
            s3.put_object(Bucket=owner['bucket'], Key=key, Body=data, IfNoneMatch='*')
        except ClientError as exc:
            if exc.response['Error']['Code'] not in ('PreconditionFailed', '412'): raise
            if s3.get_object(Bucket=owner['bucket'], Key=key)['Body'].read() != data: raise ValueError('Recovery evidence changed')
        journal.update(workspace=workspace, archive_command=command, failed_receipt_key=key,
                       started_at=time.time(), deadline=deadline); save()
    # Reinstate the same original CPU deadline guard, removed by the retain finalizer.
    scheduler = campaign.infra.aws('scheduler')
    expression = 'at(' + datetime.fromtimestamp(deadline, timezone.utc).strftime('%Y-%m-%dT%H:%M:%S') + ')'
    target = dict(Arn='arn:aws:scheduler:::aws-sdk:ec2:stopInstances', RoleArn=owner['role'],
                  Input=json.dumps({'InstanceIds': [cpu]}))
    try:
        guard = scheduler.get_schedule(Name=owner['guard'])
        if (guard['ScheduleExpression'] != expression or guard['State'] != 'ENABLED'
                or guard['Target']['RoleArn'] != owner['role'] or guard['Target']['Arn'] != target['Arn']
                or json.loads(guard['Target']['Input']) != {'InstanceIds': [cpu]}):
            raise ValueError('Original CPU guard identity changed')
    except scheduler.exceptions.ResourceNotFoundException:
        scheduler.create_schedule(Name=owner['guard'], ScheduleExpression=expression,
            ScheduleExpressionTimezone='UTC', FlexibleTimeWindow={'Mode': 'OFF'},
            ActionAfterCompletion='DELETE', Target=target)
    if hosts[cpu] == 'stopped':
        if journal.get('start_requested'):
            raise ValueError('Controller stopped after recovery start; inspect instead of restarting')
        journal['start_requested'] = time.time(); save()
        ec2.start_instances(InstanceIds=[cpu])
    elif hosts[cpu] not in ('pending', 'running'):
        raise ValueError('Retained controller is not restartable')
    ec2.get_waiter('instance_running').wait(InstanceIds=[cpu], WaiterConfig={'Delay': 5, 'MaxAttempts': 60})
    payload = script(owner['bucket'], journal['failed_receipt_key'], workspace, deadline)
    journal['command_requested'] = time.time(); save()
    timeout = min(7200, int(deadline - time.time() - 1200))
    journal['command'] = campaign.send(cpu, payload, timeout); save()
    print(json.dumps({'command': journal['command'], 'controller': cpu,
                      'gpu_restarted': False, 'deadline': deadline, 'journal': str(path)}))
