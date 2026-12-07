"""Run-specific AWS ownership and independent finalization for the canonical runner."""
import base64
import ast
import hashlib
import json
import time
import zlib
from urllib.parse import urlparse
from uuid import uuid5, NAMESPACE_URL

from botocore.exceptions import ClientError

from infra.aws import campaign


def verify_archive(archive):
    location = urlparse(archive['artifact'])
    if location.scheme != 's3' or location.netloc != campaign.base['Bucket'] or not location.path.startswith('/jobs/'):
        raise ValueError('Unexpected archive location')
    digest = hashlib.sha256()
    with campaign.infra.aws('s3').get_object(Bucket=location.netloc, Key=location.path.lstrip('/'))['Body'] as body:
        for chunk in iter(lambda: body.read(8 * 1024**2), b''):
            digest.update(chunk)
    if digest.hexdigest() != archive['sha256']:
        raise ValueError('Durable archive checksum mismatch')
    return archive


def document(fixed, role, *, incomplete=False, segmented=False, evaluation_count=None, evaluation_only=False):
    source = (campaign.ROOT / 'infra/runtime/finish.py').read_text()
    tree = ast.parse(source)
    payload = {**fixed, 'manifest': '{{ Manifest }}', 'execution': '{{ automation:EXECUTION_ID }}'}

    def execute(name, handler, extra=None, next_step=None):
        # Embed only this handler and its dependencies, below SSM's 64 KiB limit.
        needed = {'verify': {'_SHA256Context', '_ContinuedSHA256', 'archive_digest', 'read', 'verify'},
                  'record': {'read', 'record'}, 'stop': {'stop'}, 'probe': {'probe'}}[handler]
        script = '\n'.join(ast.get_source_segment(source, node) for node in tree.body
            if isinstance(node, (ast.Import, ast.ImportFrom)) or getattr(node, 'name', None) in needed)
        encoded = base64.b64encode(zlib.compress(script.encode())).decode()
        script = "import base64,zlib\nexec(zlib.decompress(base64.b64decode(" + repr(encoded) + ")).decode())\n"
        step = dict(name=name, action='aws:executeScript', timeoutSeconds=600,
                    inputs=dict(Runtime='python3.11', Handler=handler, Script=script,
                                InputPayload={**payload, **(extra or {})}))
        if next_step:
            step['nextStep'] = next_step
        return step

    # executeScript has a hard ten-minute limit. Give each full archive its own
    # bounded readback instead of sharing that limit across all four objects.
    names = ['VerifySubmission', 'VerifyEvaluation', 'VerifyWorkspace', 'VerifyController']
    if evaluation_count is not None:
        names = ['VerifyArtifact' + str(i) for i in range(3 + 2 * evaluation_count + (not evaluation_only))] + ['VerifyController']
    if incomplete:
        names.remove('VerifyEvaluation')
    specifications = [(name, index, None) for index, name in enumerate(names)]
    if segmented:
        workspace_index = names.index('VerifyWorkspace')
        specifications[workspace_index:workspace_index + 1] = [
            ('VerifyWorkspace' + (str(segment + 1) if segment else ''), workspace_index, segment)
            for segment in range(3)]
        names = [name for name, _, _ in specifications]
    verification = []
    for position, (name, index, segment) in enumerate(specifications):
        extra = {'archive_index': index}
        if segment is not None:
            extra['archive_segment'] = segment
            if segment:
                extra['checkpoint'] = '{{ ' + names[position - 1] + '.Checkpoint }}'
        step = execute(name, 'verify', extra,
                       next_step=names[position + 1] if position + 1 < len(names) else 'Choose')
        if segment is not None:
            step['outputs'] = [dict(Name='Checkpoint', Selector='$.Payload.checkpoint', Type='String')]
        step.update(onFailure='step:Retain')
        verification.append(step)
    verification[-1]['outputs'] = [dict(Name='Mode', Selector='$.Payload.mode', Type='String')]
    if evaluation_count is not None:
        # A fixed, bounded aws:loop keeps the document below 64 KiB even for
        # thirty requests. Each artifact retains its own executeScript deadline.
        item = execute('VerifyOne', 'verify', {'archive_index': '{{ VerifyArtifacts.CurrentIteratorValue }}'})
        item['onFailure'] = 'step:Retain'
        loop = dict(name='VerifyArtifacts', action='aws:loop', onFailure='step:Retain', nextStep='VerifyController',
                    inputs=dict(Iterators=[str(i) for i in range(len(names) - 1)], IteratorDataType='Integer',
                                Steps=[item]))
        verification = [loop, verification[-1]]
        names = ['VerifyArtifacts', 'VerifyController']
    delete = dict(name='Delete', action='aws:executeAwsApi', onFailure='step:Retain', nextStep='WaitDeleted',
                  inputs=dict(Service='cloudformation', Api='DeleteStack', StackName=fixed['stack']))
    wait = dict(name='WaitDeleted', action='aws:waitForAwsResourceProperty', timeoutSeconds=1200,
                onFailure='step:Retain', nextStep='Stop', inputs=dict(Service='cloudformation', Api='DescribeStacks',
                    StackName=fixed['stack'], PropertySelector='$.Stacks[0].StackStatus', DesiredValues=['DELETE_COMPLETE']))
    stop = execute('Stop', 'stop', next_step='WaitStopped')
    stop.update(onFailure='step:Retain', maxAttempts=3)
    wait_cpu = dict(name='WaitStopped', action='aws:waitForAwsResourceProperty', timeoutSeconds=600,
                    onFailure='step:Retain', nextStep='Success', inputs=dict(Service='ec2', Api='DescribeInstances',
                        InstanceIds=[fixed['controller']], PropertySelector='$.Reservations[0].Instances[0].State.Name',
                        DesiredValues=['stopped']))
    success = execute('Success', 'record', {'success': True})
    success.update(isEnd=True, onFailure='step:Retain', maxAttempts=3)
    retain = execute('Retain', 'stop', next_step='WaitRetained')
    retain['maxAttempts'] = 3
    wait_retained = {**wait_cpu, 'name': 'WaitRetained', 'nextStep': 'Failure'}
    wait_retained.pop('onFailure')
    failure = execute('Failure', 'record', {'success': False})
    failure.update(isEnd=True, maxAttempts=3)
    probe = execute('Probe', 'probe')
    probe['isEnd'] = True
    mode = 'incomplete' if incomplete else 'cleanup'
    modes = ['evaluations', 'deferred', 'cleanup'] if evaluation_count is not None else [mode]
    return dict(schemaVersion='0.3', description='Finalize exactly one frozen Open Binder Design campaign',
                assumeRole=role, parameters={'Manifest': dict(type='String', allowedPattern=fixed['prefix'] + '/finish-(' + '|'.join(modes) + '|retain).json'),
                                            'CheckOnly': dict(type='String', default='false', allowedValues=['true','false'])},
                mainSteps=[dict(name='Check',action='aws:branch',inputs=dict(Choices=[dict(NextStep='Probe',Variable='{{ CheckOnly }}',StringEquals='true')],Default=names[0])),
                    probe, *verification, dict(name='Choose', action='aws:branch', inputs=dict(
                    Choices=[dict(NextStep='Delete', Variable='{{ VerifyController.Mode }}', StringEquals=m) for m in modes], Default='Retain')),
                    delete, wait, stop, wait_cpu, success, retain, wait_retained, failure])


def provision(state):
    """Operator-only setup; never grants launch/acquisition permissions to either host."""
    plan = state['plan']
    thread = plan['thread']
    account, region = plan['account'], plan['region']
    worker = campaign.state['outputs']['InstanceId']
    cpu = campaign.base['ControllerInstanceId']
    stack = campaign.infra.stack(campaign.STACK)
    if stack['StackStatus'] != 'CREATE_COMPLETE':
        raise ValueError('Handoff requires the existing acquired deployment')
    recovery = state.get('lifecycle_recovery') or state.get('readiness_recovery', {})
    predecessor = recovery.get('previous', {}).get('id', '')
    ident = hashlib.sha256((thread + stack['StackId'] + predecessor).encode()).hexdigest()[:20]
    name = 'open-binder-design-finish-' + ident
    prefix = 'jobs/campaign-lifecycle/' + ident
    bucket = campaign.base['Bucket']
    role_arn = f'arn:aws:iam::{account}:role/{name}'
    resources = {r['LogicalResourceId']: r['PhysicalResourceId'] for r in campaign.infra.aws('cloudformation').list_stack_resources(
        StackName=stack['StackId'])['StackResourceSummaries']}
    guard = name + '-cpu-guard'
    fixed = dict(id=ident, thread=thread, bucket=bucket, prefix=prefix, worker=worker, controller=cpu,
                 stack=stack['StackId'], volume=campaign.state['outputs']['ModelVolumeId'], guard=guard)
    ec2_arns = [f'arn:aws:ec2:{region}:{account}:{kind}/{rid}' for kind, rid in (
        ('instance',worker), ('instance',cpu), ('volume',fixed['volume']),
        ('security-group',resources['SandboxSecurityGroup']))]
    if resources.get('CapacityBlockLaunchTemplate'):
        ec2_arns.append(f"arn:aws:ec2:{region}:{account}:launch-template/{resources['CapacityBlockLaunchTemplate']}")
    iam = campaign.infra.aws('iam')
    trust = dict(Version='2012-10-17', Statement=[dict(Effect='Allow', Principal={'Service': ['ssm.amazonaws.com','scheduler.amazonaws.com']},
        Action='sts:AssumeRole', Condition={'StringEquals': {'aws:SourceAccount': account}})])
    try:
        iam.create_role(RoleName=name, AssumeRolePolicyDocument=json.dumps(trust),
                        Tags=[dict(Key='Project',Value='open-binder-design'),dict(Key='Thread',Value=thread)])
    except iam.exceptions.EntityAlreadyExistsException:
        existing = iam.get_role(RoleName=name)['Role']
        if {x['Key']:x['Value'] for x in existing.get('Tags',[])}.get('Thread') != thread:
            raise ValueError('Finalizer role ownership mismatch')
    policy = dict(Version='2012-10-17', Statement=[
        dict(Effect='Allow',Action=['s3:GetObject'],Resource=f'arn:aws:s3:::{bucket}/jobs/*'),
        dict(Effect='Allow',Action=['s3:PutObject'],Resource=f'arn:aws:s3:::{bucket}/{prefix}/*'),
        dict(Effect='Allow',Action=['ssm:GetAutomationExecution'],Resource=f'arn:aws:ssm:{region}:{account}:automation-execution/*'),
        dict(Effect='Allow',Action=['ec2:DescribeInstances','ec2:DescribeVolumes','ec2:DescribeSecurityGroups',
             'ec2:DescribeLaunchTemplates','ec2:DescribeLaunchTemplateVersions'],Resource='*'),
        dict(Effect='Allow',Action=['ec2:StopInstances'],Resource=ec2_arns[:2]),
        dict(Effect='Allow',Action=['ec2:TerminateInstances','ec2:DetachVolume','ec2:DeleteVolume',
             'ec2:DeleteSecurityGroup','ec2:DeleteLaunchTemplate'],Resource=[a for a in ec2_arns if a != ec2_arns[1]]),
        dict(Effect='Allow',Action=['cloudformation:DeleteStack','cloudformation:DescribeStacks','cloudformation:DescribeStackEvents',
             'cloudformation:ListStackResources'],Resource=stack['StackId']),
        dict(Effect='Allow',Action=['iam:GetRole','iam:GetRolePolicy','iam:DeleteRole','iam:DeleteRolePolicy','iam:ListRolePolicies','iam:ListAttachedRolePolicies'],
             Resource=f"arn:aws:iam::{account}:role/{resources['DeadlineRole']}"),
        dict(Effect='Allow',Action=['scheduler:GetSchedule','scheduler:DeleteSchedule'],Resource=[
             f"arn:aws:scheduler:{region}:{account}:schedule/default/{resources['DeadlineSchedule']}",
             f'arn:aws:scheduler:{region}:{account}:schedule/default/{guard}'])])
    iam.put_role_policy(RoleName=name,PolicyName='FinishThisCampaign',PolicyDocument=json.dumps(policy))
    content = document(fixed, role_arn, incomplete='archive_only_at' in plan,
                       segmented='archive_only_at' in plan,
                       evaluation_count=(len(plan.get('evaluation_queue', [None])) if state.get('portable_evaluation') else None),
                       evaluation_only=bool(plan.get('evaluation_queue')))
    if len(json.dumps(content).encode()) > 65536:
        raise ValueError('Pinned finalizer exceeds SSM document size; reduce this evaluation queue')
    campaign.infra.aws('s3').put_object(Bucket=bucket,Key=prefix+'/probe.json',Body=json.dumps({'id':ident}).encode())
    try:
        campaign.infra.aws('s3').put_object(Bucket=bucket,Key=prefix+'/cancel.json',Body=b'{"requested":false}',IfNoneMatch='*')
    except ClientError as exc:
        if exc.response['Error']['Code'] not in ('PreconditionFailed','412'):raise
    if state.get('portable_evaluation'):
        try:
            campaign.infra.aws('s3').put_object(Bucket=bucket,Key=prefix+'/evaluation-pause.json',Body=b'{"requested":false}',IfNoneMatch='*')
        except ClientError as exc:
            if exc.response['Error']['Code'] not in ('PreconditionFailed','412'):raise
    ssm = campaign.infra.aws('ssm')
    try:
        response = ssm.create_document(Name=name, DocumentType='Automation', DocumentFormat='JSON', Content=json.dumps(content))
        version = response['DocumentDescription']['DocumentVersion']
    except ssm.exceptions.DocumentAlreadyExists:
        saved = ssm.get_document(Name=name, DocumentVersion='$LATEST')
        if json.loads(saved['Content']) != content:
            response=ssm.update_document(Name=name,DocumentVersion='$LATEST',DocumentFormat='JSON',Content=json.dumps(content))
            version=response['DocumentDescription']['DocumentVersion']
        else:
            version = saved['DocumentVersion']
    controller = campaign.infra.aws('ec2').describe_instances(InstanceIds=[cpu])['Reservations'][0]['Instances'][0]
    profile = controller['IamInstanceProfile']['Arn'].rsplit('/',1)[-1]
    host_role = iam.get_instance_profile(InstanceProfileName=profile)['InstanceProfile']['Roles'][0]['RoleName']
    host_policy = dict(Version='2012-10-17', Statement=[
        dict(Effect='Allow',Action=['cloudformation:DescribeStacks'],Resource=[stack['StackId'],
             f'arn:aws:cloudformation:{region}:{account}:stack/{campaign.infra.BASE}/*',
             f'arn:aws:cloudformation:{region}:{account}:stack/{campaign.infra.CPU}/*']),
        dict(Effect='Allow',Action=['ec2:DescribeInstances','ssm:DescribeInstanceInformation','ssm:GetCommandInvocation'],Resource='*'),
        dict(Effect='Allow',Action=['ssm:SendCommand'],Resource=[f'arn:aws:ssm:{region}::document/AWS-RunShellScript',
             f'arn:aws:ec2:{region}:{account}:instance/{worker}',f'arn:aws:ec2:{region}:{account}:instance/{cpu}']),
        # Live controller-role probes reject document/definition ARNs despite
        # IAM simulation allowing them. The invocation permission needs '*';
        # execution powers remain bounded by the exact PassRole and finish role.
        dict(Effect='Allow',Action=['ssm:StartAutomationExecution'],Resource='*',
             Condition={'StringEquals': {'aws:RequestedRegion':region}}),
        dict(Effect='Allow',Action=['iam:PassRole'],Resource=role_arn,
             Condition={'StringEquals': {'iam:PassedToService':'ssm.amazonaws.com'}})])
    iam.put_role_policy(RoleName=host_role,PolicyName='Lifecycle-'+ident,PolicyDocument=json.dumps(host_policy))
    scheduler = campaign.infra.aws('scheduler')
    try:
        scheduler.get_schedule(Name=guard)
    except scheduler.exceptions.ResourceNotFoundException:
        for attempt in range(6):
            try:
                scheduler.create_schedule(Name=guard,ScheduleExpression='at('+campaign.state['deadline']+')',
                    ScheduleExpressionTimezone='UTC',FlexibleTimeWindow={'Mode':'OFF'},ActionAfterCompletion='DELETE',
                    Target=dict(Arn='arn:aws:scheduler:::aws-sdk:ec2:stopInstances',RoleArn=role_arn,
                                Input=json.dumps({'InstanceIds':[cpu]}),RetryPolicy={'MaximumRetryAttempts':3,'MaximumEventAgeInSeconds':300}))
                break
            except scheduler.exceptions.ValidationException as exc:
                if 'assume the role' not in str(exc) or attempt==5:raise
                time.sleep(min(20,2**attempt))  # A new IAM role can take time to propagate.
    return dict(id=ident,owner='aws',document=name,document_version=version,role=role_arn,
                bucket=bucket,prefix=prefix,status_key=prefix+'/status.json',receipt_key=prefix+'/receipt.json',
                guard=guard,stack_id=stack['StackId'],controller=cpu,worker=worker)


def publish(state):
    owner = state.get('lifecycle')
    if owner:
        campaign.infra.aws('s3').put_object(Bucket=owner['bucket'],Key=owner['status_key'],
            Body=(json.dumps(state,indent=2)+'\n').encode(),ContentType='application/json')


def request_finish(state, mode):
    owner = state['lifecycle']
    key = owner['prefix'] + '/finish-' + mode + '.json'
    s3 = campaign.infra.aws('s3')
    frozen = {**state, 'finish_mode':mode}
    if mode in ('cleanup', 'deferred'):
        frozen['verified_archives'] = [state['design_result']['archive'],state['evaluation_result']['archive'],
                                       state['workspace_archive'],state['controller_archive']]
    elif mode == 'evaluations':
        frozen['verified_archives'] = [*state['evaluation_archives'], state['workspace_archive'], state['controller_archive']]
    elif mode == 'incomplete':
        frozen['verified_archives'] = [state['design_result']['archive'],
                                       state['workspace_archive'],state['controller_archive']]
    data = (json.dumps(frozen,indent=2)+'\n').encode()
    try:
        s3.put_object(Bucket=owner['bucket'],Key=key,Body=data,ContentType='application/json',IfNoneMatch='*')
    except ClientError as exc:
        if exc.response['Error']['Code'] not in ('PreconditionFailed','412'):
            raise
        with s3.get_object(Bucket=owner['bucket'],Key=key)['Body'] as body:
            existing=json.loads(body.read())
        if existing['lifecycle'] != owner or existing['finish_mode'] != mode:
            raise ValueError('Frozen finalization ownership changed')
    token=str(uuid5(NAMESPACE_URL,owner['id']+mode))
    result=campaign.infra.aws('ssm').start_automation_execution(DocumentName=owner['document'],
        DocumentVersion=owner['document_version'],Parameters={'Manifest':[key]},ClientToken=token)
    state.update(phase='finalizing',finish_mode=mode,finalizer_execution=result['AutomationExecutionId'])


def install(state):
    """Transfer ownership only after the AWS service has adopted the exact saved records."""
    if state['phase'] not in ('acquired','validating','validating-evaluation','ready','search','evaluation'):
        raise ValueError('Handoff requires an acquired nonterminal campaign')
    if state.get('lifecycle'):
        raise ValueError('This campaign already has an AWS owner')
    state['lifecycle']=provision(state)
    state['lifecycle']['handoff']='pending'
    return state


def probe(state, save):
    """Gate adoption on live controller SSM access and the read-only finalizer."""
    owner=state['lifecycle']
    ssm=campaign.infra.aws('ssm')
    if not owner.get('host_probe_execution'):
        if not owner.get('host_probe_command'):
            # Persist intent before SendCommand: a lost response needs inspection,
            # never another command with potentially different side effects.
            if owner.get('host_probe_requested_at'):
                raise RuntimeError('Uncertain controller-role probe; inspect the original SSM command')
            request=dict(DocumentName=owner['document'],DocumentVersion=owner['document_version'],
                Parameters={'Manifest':[owner['prefix']+'/finish-retain.json'],'CheckOnly':['true']},
                ClientToken=str(uuid5(NAMESPACE_URL,owner['id']+'hostprobe'+owner['document_version'])))
            permission_wait=900
            script='''/opt/open-binder-design/venv/bin/python - <<'PROBE'
import boto3,json,time
from botocore.exceptions import ClientError
request=json.loads(%r)
ssm=boto3.client('ssm',region_name=%r)
# Live grants have lagged IAM readback/simulation beyond three minutes.
# Keep the installed hosts while waiting, without widening their permissions.
# Readiness uses this exact API; do not hand ownership over before it works.
deadline=time.monotonic()+%d
while True:
    try:
        ssm.describe_instance_information(Filters=[{'Key':'InstanceIds','Values':[%r]}])
        break
    except ClientError as exc:
        if exc.response['Error']['Code']!='AccessDeniedException' or time.monotonic()>=deadline:
            raise
        time.sleep(5)
print(json.dumps(ssm.start_automation_execution(**request)))
PROBE''' % (json.dumps(request),state['plan']['region'],permission_wait,owner['worker'])
            owner['host_probe_requested_at']=time.time(); save(state)
            owner['host_probe_command']=campaign.send(owner['controller'],script,permission_wait+120); save(state)
        campaign.await_command(owner['controller'],owner['host_probe_command'])
        from infra.run import remote_status
        result=json.loads(remote_status(owner['controller'],owner['host_probe_command']))
        owner['host_probe_execution']=result['AutomationExecutionId']; save(state)
    deadline=time.monotonic()+180
    while True:
        result=ssm.get_automation_execution(AutomationExecutionId=owner['host_probe_execution'])['AutomationExecution']
        if result['AutomationExecutionStatus']=='Success':
            return
        if result['AutomationExecutionStatus'] not in ('Pending','InProgress','Waiting'):
            raise RuntimeError('AWS lifecycle adoption probe failed: '+result['AutomationExecutionStatus'])
        if time.monotonic()>=deadline:
            raise TimeoutError('AWS adoption probe is still running; resume the saved execution with advance')
        time.sleep(3)


def cloud_status(state):
    """Read cloud evidence without rewriting the local handoff or frozen run."""
    owner=state['lifecycle']
    s3=campaign.infra.aws('s3')
    for key in (owner['receipt_key'],owner['status_key']):
        try:
            response=s3.get_object(Bucket=owner['bucket'],Key=key)
        except ClientError as exc:
            if exc.response['Error']['Code'] not in ('NoSuchKey','404'):
                raise
            continue
        with response['Body'] as body:
            result=json.loads(body.read())
        if result['lifecycle']['id']!=owner['id'] or result['plan']!=state['plan']:
            raise ValueError('Cloud status belongs to another frozen run')
        return dict(source='s3://'+owner['bucket']+'/'+key,
                    saved_at=response['LastModified'].isoformat(),state=result)
    raise ValueError('No AWS lifecycle status has been published yet')


def start(state):
    owner=state['lifecycle']
    records={name:json.loads((campaign.STATE.parent/name).read_text()) for name in ('campaign.json','shakeout.json')}
    records['shakeout.json']=state
    encoded=base64.b64encode(json.dumps(records).encode()).decode()
    adoption = f"r=json.loads(base64.b64decode('{encoded}'))"
    if state.get('portable_evaluation'):
        from infra.runtime.evaluation import request as requests
        ref = requests.put(campaign.infra.aws('s3'), owner['bucket'], owner['prefix'] + '/adoption', requests.encoded(records))
        adoption = ('import boto3\nfrom infra.runtime.evaluation.request import read\n'
                    'r=json.loads(read(boto3.client("s3"), ' + repr(ref) + '))')
    python = '/opt/open-binder-design/venv/bin/python' if state.get('portable_evaluation') else 'python3'
    script=f'''cd /opt/open-binder-design/project
{python} - <<'STATE'
import base64,json
from infra.runtime.lifecycle import adopt_records
{adoption}
adopt_records(r)
STATE
cat > /etc/systemd/system/open-binder-design-lifecycle.service <<'UNIT'
[Unit]
Description=AWS-owned Open Binder Design lifecycle
After=network-online.target
StartLimitIntervalSec=0
[Service]
WorkingDirectory=/opt/open-binder-design/project
ExecStart=/opt/open-binder-design/venv/bin/python -m infra.runtime.lifecycle
Restart=on-failure
RestartSec=30
TimeoutStopSec=30
UMask=0077
[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable --now open-binder-design-lifecycle
systemctl is-active open-binder-design-lifecycle
'''
    cid=campaign.send(owner['controller'],script,120)
    # Persist before awaiting; an uncertain response never authorizes another install.
    state['lifecycle']['handoff_command']=cid
    return cid
