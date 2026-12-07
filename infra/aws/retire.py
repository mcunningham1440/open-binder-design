"""Explicit retirement of one stopped deployment, invoked only by prepare.py.

Retain the artifact bucket and model snapshots; replace the controller disk with
an encrypted recovery snapshot. The journal fences uncertain snapshot requests
and pins CloudFormation IDs so retries cannot delete a replacement deployment.
"""
import ast
import base64
import fcntl
import hashlib
import json
from pathlib import Path
import re
import time
from urllib.parse import urlparse
from uuid import NAMESPACE_URL, uuid5
import zlib

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from infra.aws import deploy
from infra.aws.incomplete import encode, immutable
from infra.inputs.config import deployment_id
from infra.runtime.finish import archive_digest
from infra.runtime import finish


def records(folder):
    names = ('aws.json', 'shakeout.json', 'campaign.json', 'prepared-image.json',
             'tool-suite-snapshot.json', 'subnets.json')
    return {name: json.loads((folder / name).read_text()) for name in names
            if (folder / name).exists()}


def identity(config):
    plan = dict(account=config['Account'], region=config['Region'])
    if config.get('Deployment'):
        plan['deployment'] = config['Deployment']
    deployment_id(plan)
    if not re.fullmatch(r'\d{12}', plan['account']) or plan['region'] not in ('us-east-2', 'us-west-2'):
        raise ValueError('Retirement requires this project’s saved AWS account and region')
    return plan


def outputs(stack):
    return {v['OutputKey']: v['OutputValue'] for v in stack.get('Outputs', [])}


def bucket_retained(cfn, stack_id):
    body = cfn.get_template(StackName=stack_id)['TemplateBody']
    if isinstance(body, str):
        try:
            body = json.loads(body)
        except ValueError:
            # Accept only this project's explicit YAML resource, without a YAML dependency.
            blocks = re.findall(r'^  Artifacts:\n((?:^    .*\n|^\n)+)', body, re.MULTILINE)
            if (len(blocks) != 1 or not re.search(r'^    Type: AWS::S3::Bucket$', blocks[0], re.MULTILINE)
                    or not re.search(r'^    DeletionPolicy: Retain$', blocks[0], re.MULTILINE)):
                raise ValueError('Live base template must explicitly retain the Artifacts bucket')
            return
    resource = body['Resources']['Artifacts']
    if resource['Type'] != 'AWS::S3::Bucket' or resource.get('DeletionPolicy') != 'Retain':
        raise ValueError('Live base template must explicitly retain the Artifacts bucket')


def terminal_evidence(saved, plan, config, s3):
    frozen, acquisition = saved.get('shakeout.json', {}), saved.get('campaign.json', {})
    if frozen and any(frozen['plan'].get(k, '') != plan.get(k, '') for k in ('account', 'region', 'deployment')):
        raise ValueError('Frozen run belongs to another deployment')
    if acquisition and any(acquisition.get(k, '') != plan.get(k, '') for k in ('account', 'region', 'deployment')):
        raise ValueError('Acquisition belongs to another deployment')
    owner = frozen.get('lifecycle')
    if owner:
        if owner['bucket'] != config['Bucket'] or owner['controller'] != config['ControllerInstanceId']:
            raise ValueError('Frozen lifecycle has another bucket/controller')
        with s3.get_object(Bucket=owner['bucket'], Key=owner['receipt_key'])['Body'] as body:
            receipt = json.loads(body.read())
        if (receipt.get('phase') != 'finished' or not receipt.get('cleanup_verified')
                or not receipt.get('controller_stopped') or receipt.get('plan') != frozen['plan']
                or receipt.get('plan_sha256') != frozen['plan_sha256']
                or any(receipt['lifecycle'].get(k) != owner.get(k)
                       for k in ('id', 'bucket', 'controller', 'worker', 'stack_id', 'receipt_key'))):
            raise ValueError('A matching successful terminal cleanup receipt is required')
        mode = receipt.get('finish_mode')
        if mode == 'evaluations' and receipt.get('portable_evaluation'):
            if receipt.get('evaluation_result', {}).get('status') != 'finished':
                raise ValueError('Evaluation queue lacks terminal results')
            archives = [*receipt['evaluation_archives'], receipt['workspace_archive'], receipt['controller_archive']]
        else:
            archives = [receipt['design_result']['archive'], receipt['workspace_archive'], receipt['controller_archive']]
        if mode == 'cleanup':
            archives.insert(1, receipt['evaluation_result']['archive'])
        elif mode == 'deferred' and receipt.get('portable_evaluation') and receipt.get('outcome') == 'design_complete_evaluation_pending':
            archives.insert(1, receipt['evaluation_request'])
        elif mode == 'evaluations' and receipt.get('portable_evaluation'):
            pass
        elif mode != 'incomplete' or receipt.get('outcome') != 'cancelled_early':
            raise ValueError('Unknown terminal archival mode')
        if archives != receipt.get('verified_archives'):
            raise ValueError('Terminal archive inventory does not match the cleanup receipt')
        return receipt, archives
    if acquisition and not acquisition.get('cleanup_verified'):
        raise ValueError('Finish builder/control/run cleanup before retiring its deployment')
    archives = []
    if acquisition.get('outputs'):
        archives.append(acquisition['workspace_archive'])
    elif acquisition:
        archives.append(acquisition['failed_acquisition_archive'])
    if frozen and not frozen.get('validation_only') and not acquisition.get('cpu_only'):
        if frozen.get('phase') == 'finished':
            archives.extend(frozen[k]['archive'] for k in ('design_result', 'evaluation_result'))
        elif frozen.get('phase') != 'waiting':
            raise ValueError('Scientific run has no terminal cleanup evidence')
    return None, archives


def inventory(plan, config, journal=None):
    """Read live ownership/state before every destructive step."""
    cfn, ec2 = deploy.aws('cloudformation'), deploy.aws('ec2')
    worker = deploy.stack(deploy.stack_name('campaign', plan))
    if worker and worker['StackStatus'] != 'DELETE_COMPLETE':
        raise ValueError('Worker stack still exists; finish or recover the run before retirement')
    stacks = {}
    for component in ('controller', 'capacity-network', 'base'):
        current = deploy.stack(deploy.stack_name(component, plan))
        if current and current['StackStatus'] == 'DELETE_COMPLETE':
            current = None
        expected = journal['stacks'].get(component) if journal else None
        if journal and current and (not expected or current['StackId'] != expected['id']):
            raise ValueError('Replacement stack detected; retirement never follows a reused name')
        if current:
            if current['StackStatus'] not in ('CREATE_COMPLETE', 'UPDATE_COMPLETE', 'DELETE_IN_PROGRESS', 'DELETE_FAILED'):
                raise ValueError('Stack is not stable: ' + current['StackName'])
            stacks[component] = dict(id=current['StackId'], status=current['StackStatus'])
        if component == 'base' and current:
            if outputs(current)['Bucket'] != config['Bucket']:
                raise ValueError('Base bucket differs from the saved deployment')
            bucket_retained(cfn, current['StackId'])
        if component == 'controller' and current and outputs(current).get('InstanceId') != config['ControllerInstanceId']:
            raise ValueError('Controller differs from the saved deployment')
    if not journal and (set(stacks) != {'controller', 'capacity-network', 'base'}
                        or any(s['status'].startswith('DELETE') for s in stacks.values())):
        raise ValueError('Retirement requires intact base, controller and capacity-network stacks')
    # Search by stack tag as well as saved instance ID: never ignore a live replacement.
    hosts = [i for page in ec2.get_paginator('describe_instances').paginate(Filters=[
        {'Name': 'tag:aws:cloudformation:stack-name', 'Values': [deploy.stack_name('controller', plan),
                                                              deploy.stack_name('campaign', plan)]},
        {'Name': 'instance-state-name', 'Values': ['pending', 'running', 'stopping', 'stopped', 'shutting-down']}])
             for r in page['Reservations'] for i in r['Instances']]
    if any(i['InstanceId'] != config['ControllerInstanceId'] or i['State']['Name'] != 'stopped' for i in hosts):
        raise ValueError('Retirement requires only the original, stopped controller; active/recovery hosts remain')
    disk = None
    if hosts:
        mappings = hosts[0]['BlockDeviceMappings']
        if len(mappings) != 1 or mappings[0]['DeviceName'] != hosts[0]['RootDeviceName']:
            raise ValueError('Unexpected controller disks; preserve them explicitly before retirement')
        volume_id = mappings[0]['Ebs']['VolumeId']
        volume = ec2.describe_volumes(VolumeIds=[volume_id])['Volumes'][0]
        if (not volume['Encrypted'] or volume['State'] != 'in-use'
                or [a['InstanceId'] for a in volume['Attachments']] != [config['ControllerInstanceId']]
                or not mappings[0]['Ebs']['DeleteOnTermination']):
            raise ValueError('Expected one encrypted controller root disk deleted on termination')
        disk = dict(id=volume_id, size=volume['Size'])
        if journal and disk != journal['disk']:
            raise ValueError('Controller disk changed during retirement')
    elif not journal or 'controller' in stacks and stacks['controller']['status'] != 'DELETE_IN_PROGRESS':
        raise ValueError('Original stopped controller is missing')
    if journal and not journal.get('deleting') and set(stacks) != set(journal['stacks']):
        raise ValueError('A stack disappeared before recovery preservation completed')
    return stacks, disk


def headers(s3, bucket, archive):
    location = urlparse(archive['artifact'])
    if (location.scheme != 's3' or location.netloc != bucket or not location.path.startswith('/jobs/')
            or not re.fullmatch(r'[0-9a-f]{64}', archive['sha256'])):
        raise ValueError('Archive must have a SHA256 and belong to this deployment bucket')
    key = location.path[1:]
    head = s3.head_object(Bucket=bucket, Key=key)
    if head['ContentLength'] <= 0:
        raise ValueError('Empty recovery archive')
    return key, {k: head[k] for k in ('ContentLength', 'ETag', 'VersionId') if k in head}


def verification_document(journal, objects):
    """Run the existing range/hash implementation inside AWS, without host actions."""
    source = Path(finish.__file__).read_text()
    needed = {'_SHA256Context', '_ContinuedSHA256', 'archive_digest'}
    script = '\n'.join(ast.get_source_segment(source, n) for n in ast.parse(source).body
        if isinstance(n, (ast.Import, ast.ImportFrom)) or getattr(n, 'name', None) in needed)
    script += '''
def checksum(event, context):
    s3 = boto3.client('s3')
    head = s3.head_object(Bucket=event['bucket'], Key=event['key'])
    if any(head.get(k) != v for k, v in event['head'].items()):
        raise ValueError('Archive identity changed before AWS verification')
    checkpoint = json.loads(event['checkpoint']) if event.get('checkpoint') else None
    result = archive_digest(s3, event['bucket'], event['key'], segment=event['segment'], checkpoint=checkpoint)
    if result.get('sha256') and result['sha256'] != event['sha256']:
        raise ValueError('Retirement archive checksum mismatch')
    if event['segment'] == 2 and 'sha256' not in result:
        raise ValueError('Archive exceeds bounded verification size')
    return {'checkpoint': json.dumps(result)}
'''
    encoded = base64.b64encode(zlib.compress(script.encode())).decode()
    script = 'import base64,zlib\nexec(zlib.decompress(base64.b64decode(' + repr(encoded) + ')).decode())\n'
    steps, outputs = [], []
    for index, obj in enumerate(objects):
        # Small request/checkpoint objects need one step; repeat the embedded
        # verifier only for actual 16-GiB ranges, keeping portable runs under 64 KiB.
        segments = max(1, (obj['head']['ContentLength'] + 16 * 1024**3 - 1) // (16 * 1024**3))
        if segments > 3:
            raise ValueError('Archive exceeds bounded verification size')
        for segment in range(segments):
            name = f'Archive{index}Part{segment}'
            event = {**obj, 'bucket': journal['bucket'], 'segment': segment}
            if segment:
                event['checkpoint'] = '{{ Archive' + str(index) + 'Part' + str(segment - 1) + '.Checkpoint }}'
            steps.append(dict(name=name, action='aws:executeScript', timeoutSeconds=600, onFailure='Abort',
                inputs=dict(Runtime='python3.11', Handler='checksum', Script=script, InputPayload=event),
                outputs=[dict(Name='Checkpoint', Selector='$.Payload.checkpoint', Type='String')]))
        outputs.append(name + '.Checkpoint')
    steps[-1]['isEnd'] = True
    return dict(schemaVersion='0.3', description='Read-only archive verification for one retired deployment',
                assumeRole=journal['terminal_receipt']['lifecycle']['role'], mainSteps=steps, outputs=outputs)


def verify_in_aws(journal, objects, s3, save):
    """Persist/rejoin one read-only Automation; archive results before removing its document."""
    document = verification_document(journal, objects)
    if len(encode(document)) > 65536:
        raise ValueError('Retirement verification document exceeds AWS 64 KiB limit')
    digest = hashlib.sha256(encode(document)).hexdigest()
    state = journal.setdefault('archive_verification', dict(
        document='open-binder-design-retire-' + journal['id'] + '-verify', sha256=digest,
        token=str(uuid5(NAMESPACE_URL, journal['id'] + digest))))
    if state['sha256'] != digest:
        raise ValueError('Pinned retirement verification source/object inventory changed')
    save()
    ssm = deploy.aws('ssm')
    if not state.get('version'):
        try:
            result = ssm.create_document(Name=state['document'], DocumentType='Automation',
                DocumentFormat='JSON', Content=encode(document).decode(),
                Tags=[dict(Key='Project', Value='open-binder-design'), dict(Key='Retirement', Value=journal['id'])])
            state['version'] = result['DocumentDescription']['DocumentVersion']
        except ClientError as exc:
            if exc.response['Error']['Code'] != 'DocumentAlreadyExists':
                raise
            existing = ssm.get_document(Name=state['document'], DocumentVersion='$LATEST')
            if json.loads(existing['Content']) != document:
                raise ValueError('Retirement verification document differs from its saved intent')
            state['version'] = existing['DocumentVersion']
        save()
    if not state.get('execution'):
        state['execution'] = ssm.start_automation_execution(DocumentName=state['document'],
            DocumentVersion=state['version'], ClientToken=state['token'])['AutomationExecutionId']
        save()
    execution = ssm.get_automation_execution(AutomationExecutionId=state['execution'])['AutomationExecution']
    status = execution['AutomationExecutionStatus']
    if status in ('Pending', 'InProgress', 'Waiting'):
        journal['phase'] = 'verifying_archives'; save()
        return False
    if status != 'Success':
        raise ValueError('AWS retirement archive verification ' + status + ': ' + execution.get('FailureMessage', ''))
    results = {}
    for index, obj in enumerate(objects):
        result = json.loads(execution['Outputs'][document['outputs'][index]][0])
        if (result.get('sha256') != obj['sha256'] or result['bucket'] != journal['bucket']
                or result['key'] != obj['key'] or result['etag'] != obj['head']['ETag']
                or result['size'] != obj['head']['ContentLength'] or result['offset'] != result['size']):
            raise ValueError('AWS archive verification result differs from the original object')
        results[obj['key']] = result
    immutable(s3, journal['bucket'], journal['prefix'] + '/archive-verification.json',
              encode(dict(document=document, execution=state['execution'], results=results)))
    # Removal is idempotent; the execution and exact document survive in S3 evidence.
    try:
        ssm.delete_document(Name=state['document'])
    except ClientError as exc:
        if exc.response['Error']['Code'] != 'InvalidDocument':
            raise
    for obj in objects:
        journal['verified'][obj['key']] = obj['head']
    state['complete'] = True; save()
    return True


def execute(folder, *, apply=False):
    folder = Path(folder).resolve()
    with (folder / 'shakeout.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        saved = records(folder)
        config = saved.get('aws.json')
        if not config:
            # Legacy deployments kept aws.json at checkout scope. Resolve their
            # identity from the original frozen run, never another checkout's file.
            frozen_plan = saved['shakeout.json']['plan']
            config = dict(Account=frozen_plan['account'], Region=frozen_plan['region'],
                          Deployment=frozen_plan.get('deployment', ''))
        plan = identity(config)
        deploy.REGION, deploy.SESSION = plan['region'], boto3.Session(region_name=plan['region'])
        if deploy.aws('sts').get_caller_identity()['Account'] != plan['account']:
            raise ValueError('Wrong AWS account')
        path = folder / 'retirement.json'
        journal = json.loads(path.read_text()) if path.exists() else None
        if 'Bucket' not in config:
            if journal:
                config.update(Bucket=journal['bucket'], ControllerInstanceId=journal['controller'])
            else:
                config.update(Bucket=outputs(deploy.stack(deploy.stack_name('base', plan)))['Bucket'],
                              ControllerInstanceId=outputs(deploy.stack(deploy.stack_name('controller', plan)))['InstanceId'])
        digest = hashlib.sha256(encode(saved)).hexdigest()
        if journal and (journal['identity'] != plan or journal['records_sha256'] != digest):
            raise ValueError('Original deployment records changed; preserve the retirement journal')
        s3 = deploy.aws('s3')
        stacks, disk = inventory(plan, config, journal)
        if not journal:
            receipt, archives = terminal_evidence(saved, plan, config, s3)
            ident = hashlib.sha256(stacks['base']['id'].encode()).hexdigest()[:24]
            resources = {r['LogicalResourceId']: r['PhysicalResourceId'] for r in
                         deploy.aws('cloudformation').list_stack_resources(StackName=stacks['base']['id'])['StackResourceSummaries']}
            if resources['Artifacts'] != config['Bucket']:
                raise ValueError('Artifact bucket is not owned by the selected base stack')
            journal = dict(identity=plan, id=ident, records_sha256=digest, stacks=stacks,
                           disk=disk, vpc=resources['VPC'], bucket=config['Bucket'], controller=config['ControllerInstanceId'],
                           archives=archives, terminal_receipt=receipt, verified={},
                           prefix='jobs/deployment-retirement/' + ident)
        for archive in journal['archives']:
            headers(s3, journal['bucket'], archive)
        if not apply:
            return dict(mode='preview', identity=plan, stacks=stacks, controller_snapshot=journal.get('snapshot'),
                        disk=journal['disk'], vpc=journal['vpc'], retained_bucket=journal['bucket'],
                        archives=journal['archives'], phase=journal.get('phase', 'ready'),
                        next='Coordinate with the experiment operator, then repeat with --execute')

        def save():
            temporary = path.with_suffix('.tmp')
            temporary.write_bytes(encode(journal)); temporary.replace(path)

        save()  # From this point local preparation/acquisition must not reuse this identity.
        immutable(s3, journal['bucket'], journal['prefix'] + '/records.json', encode(saved))
        objects = [dict(key=key, head=head, sha256=archive['sha256']) for archive in journal['archives']
                   for key, head in [headers(s3, journal['bucket'], archive)]]
        needs_verification = any(journal['verified'].get(o['key']) != o['head'] for o in objects)
        if (needs_verification and journal.get('terminal_receipt')
                and sum(o['head']['ContentLength'] for o in objects) >= 128 * 1024**2):
            if not verify_in_aws(journal, objects, s3, save):
                return journal
        for archive in journal['archives']:
            key, before = headers(s3, journal['bucket'], archive)
            if journal['verified'].get(key) != before:
                if archive_digest(s3, journal['bucket'], key) != archive['sha256']:
                    raise ValueError('Retirement archive checksum mismatch: ' + key)
                if headers(s3, journal['bucket'], archive)[1] != before:
                    raise ValueError('Retirement archive changed during verification')
                journal['verified'][key] = before; save()
        # CreateSnapshot has no idempotency token. Disable transport retries, persist
        # intent first, and only discover the tagged request after an uncertain reply.
        ec2 = deploy.SESSION.client('ec2', config=Config(connect_timeout=10, read_timeout=30,
                                                       retries={'total_max_attempts': 1}))
        if not journal.get('snapshot'):
            if journal.get('snapshot_requested'):
                found = [s for page in ec2.get_paginator('describe_snapshots').paginate(OwnerIds=[plan['account']],
                    Filters=[{'Name': 'tag:Retirement', 'Values': [journal['id']]},
                             {'Name': 'volume-id', 'Values': [journal['disk']['id']]}]) for s in page['Snapshots']]
                if len(found) != 1:
                    raise ValueError('Uncertain snapshot request; inspect AWS before retrying, no request replayed')
                journal['snapshot'] = found[0]['SnapshotId']; save()
            else:
                inventory(plan, config, journal)
                journal['snapshot_requested'] = time.time(); save()
                immutable(s3, journal['bucket'], journal['prefix'] + '/snapshot-intent.json', encode(journal))
                snapshot = ec2.create_snapshot(VolumeId=journal['disk']['id'],
                    Description='Open Binder Design retired controller recovery', TagSpecifications=[
                        dict(ResourceType='snapshot', Tags=[dict(Key='Project', Value='open-binder-design'),
                             dict(Key='Retirement', Value=journal['id']),
                             dict(Key='Controller', Value=journal['controller'])])])
                journal['snapshot'] = snapshot['SnapshotId']; save()
        snapshot = ec2.describe_snapshots(SnapshotIds=[journal['snapshot']])['Snapshots'][0]
        if (snapshot['VolumeId'] != journal['disk']['id'] or snapshot['VolumeSize'] != journal['disk']['size']
                or snapshot['OwnerId'] != plan['account'] or not snapshot['Encrypted']):
            raise ValueError('Recovery snapshot ownership or disk identity mismatch')
        if snapshot['State'] != 'completed':
            if snapshot['State'] != 'pending':
                raise ValueError('Recovery snapshot failed; original controller retained')
            journal['phase'] = 'snapshot_pending'; save()
            return journal
        preservation = {k: journal[k] for k in ('identity', 'id', 'records_sha256', 'stacks', 'disk', 'vpc', 'bucket',
                                              'controller', 'snapshot', 'archives', 'terminal_receipt')}
        immutable(s3, journal['bucket'], journal['prefix'] + '/preserved.json', encode(preservation))
        stacks, _ = inventory(plan, config, journal)
        for component in ('controller', 'capacity-network', 'base'):
            if component not in stacks:
                continue
            journal['deleting'] = component; journal['phase'] = 'deleting'; save()
            current = stacks[component]
            if current['status'] != 'DELETE_IN_PROGRESS':
                deploy.aws('cloudformation').delete_stack(StackName=current['id'])
            return journal  # Repeat to observe deletion before touching its dependencies.
        for operation, parameters, missing in (
                (ec2.describe_volumes, {'VolumeIds': [journal['disk']['id']]}, 'InvalidVolume.NotFound'),
                (ec2.describe_vpcs, {'VpcIds': [journal['vpc']]}, 'InvalidVpcID.NotFound')):
            try:
                operation(**parameters)
            except ClientError as exc:
                if exc.response['Error']['Code'] != missing:
                    raise
            else:
                raise ValueError('Retired controller disk or VPC still exists; inspect the retained resource')
        journal['phase'] = 'retired'
        journal.setdefault('retired_at', time.time())
        immutable(s3, journal['bucket'], journal['prefix'] + '/receipt.json', encode(journal))
        save()
        return journal
