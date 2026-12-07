"""Deployment helpers shared by the two operator entry points.

Existing AWS/service identities and independent stop guards remain stable.
"""
import base64
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
from pathlib import Path
import re
import shlex
import time
import tomllib

import boto3
from botocore.exceptions import ClientError
from infra.aws import deploy as infra
from infra.inputs.config import gpu_source as configured_source
from infra.inputs.config import deployment_dir, deployment_id

ROOT = Path(__file__).resolve().parents[2]
STATE = ROOT / '.open-binder-design/campaign.json'
STACK = 'open-binder-design-campaign'
GPU_AMIS = {'us-east-2': 'ami-0f5f372f671b84b92', 'us-west-2': 'ami-07d4ce96811cc1ad0'}
# AWS reclaims instance Capacity Blocks 30 minutes early. Stop five minutes
# before that boundary; the runner separately reserves time for archival.
BLOCK_END_MARGIN_SECONDS = 1800 + 300

# The operator assigns both records returned by initialize() before cloud operations.
base: dict | None = None
state: dict | None = None


def save(state):
    STATE.parent.mkdir(parents=True, exist_ok=True)
    temp = STATE.with_suffix('.tmp')
    temp.write_text(json.dumps(state, indent=2) + '\n')
    temp.replace(STATE)


def initialize(region=None, *, plan):
    global STATE, STACK
    infra.require_available(plan)
    infra.REGION = region or plan['region']
    infra.SESSION = boto3.Session(region_name=infra.REGION)
    account = infra.aws('sts').get_caller_identity()['Account']
    if (plan['account'], plan['region']) != (account, infra.REGION):
        raise ValueError('Wrong AWS account/region for this deployment')
    infra.select_deployment(plan)
    STACK = infra.stack_name('campaign', plan)
    STATE = deployment_dir(plan, ROOT) / 'campaign.json'
    base = {v['OutputKey']: v['OutputValue'] for v in infra.stack(infra.BASE)['Outputs']}
    base['Region'] = infra.REGION
    base['Account'] = account
    if deployment_id(plan):
        base['Deployment'] = deployment_id(plan)
    base['ControllerInstanceId'] = next(v['OutputValue'] for v in infra.stack(infra.CPU)['Outputs'] if v['OutputKey'] == 'InstanceId')
    frozen = STATE.with_name('shakeout.json')
    if frozen.exists():
        run = json.loads(frozen.read_text())
        if run['plan'] == plan and run.get('tracing_project', {}).get('status') == 'ready':
            base['TracingProject'] = run['tracing_project']
    infra.CONFIG_FILE.parent.mkdir(parents=True, exist_ok=True)
    infra.CONFIG_FILE.write_text(json.dumps(base, indent=2))
    saved = json.loads(STATE.read_text()) if STATE.exists() else {}
    if saved and (saved.get('account'), saved.get('region')) != (account, infra.REGION):
        raise ValueError('Campaign ownership does not match the selected AWS account/region')
    if saved and saved.get('deployment', '') != deployment_id(plan):
        raise ValueError('Campaign ownership does not match the selected deployment')
    return base, saved


def send(instance, script, timeout=3600):
    infra.wait_ssm(instance)
    result = infra.aws('ssm').send_command(InstanceIds=[instance], DocumentName='AWS-RunShellScript',
        Parameters={'commands':['bash <<\'CAMPAIGN_SCRIPT\'\nset -euo pipefail\n' + script + '\nCAMPAIGN_SCRIPT'], 'executionTimeout':[str(timeout)]},
        OutputS3BucketName=base['Bucket'], OutputS3KeyPrefix='jobs/campaign-integration/admin')
    return result['Command']['CommandId']


def await_command(instance, command):
    previous = None
    while True:
        try:
            result = infra.aws('ssm').get_command_invocation(InstanceId=instance, CommandId=command)
        except infra.aws('ssm').exceptions.InvocationDoesNotExist:
            time.sleep(1)
            continue
        if result['Status'] != previous:
            print(f"SSM {command}: {result['Status']}", flush=True)
            previous = result['Status']
        if result['Status'] not in ('Pending', 'InProgress', 'Delayed'):
            print(result.get('StandardOutputContent', '')[-4000:], flush=True)
            if result['Status'] != 'Success':
                raise RuntimeError(result['Status'] + ': ' + result.get('StandardErrorContent', '')[-3000:])
            return
        time.sleep(3)


def bundle():
    from infra.aws.bundle import source_archive
    data = source_archive()
    key = 'bootstrap/campaign/' + hashlib.sha256(data).hexdigest() + '.tar.gz'
    infra.aws('s3').put_object(Bucket=base['Bucket'], Key=key, Body=data)
    return key


def capacity_terms(block):
    """Immutable reservation identity; state and free slots change over time."""
    keys = ('CapacityReservationId', 'OwnerId', 'InstanceType', 'InstancePlatform',
            'AvailabilityZone', 'Tenancy', 'ReservationType', 'InstanceMatchCriteria')
    return {**{key: block[key] for key in keys},
            **{key: block[key].isoformat() for key in ('StartDate', 'EndDate')}}


def capacity_block(source, instance_type, zones):
    """Read and validate a pre-purchased instance reservation; never buy one."""
    ec2 = infra.aws('ec2')
    block = ec2.describe_capacity_reservations(
        CapacityReservationIds=[source['reservation_id']])['CapacityReservations'][0]
    expected = {'CapacityReservationId': source['reservation_id'], 'OwnerId': base['Account'],
                'ReservationType': 'capacity-block', 'InstanceType': instance_type,
                'Tenancy': 'default', 'InstanceMatchCriteria': 'targeted'}
    if any(block.get(key) != value for key, value in expected.items()):
        raise ValueError('Capacity Block ownership, type or launch attributes do not match the plan')
    if block['AvailabilityZone'] not in zones:
        raise ValueError('Capacity Block AZ must be among the configured availability_zones')
    image = ec2.describe_images(ImageIds=[GPU_AMIS[infra.REGION]])['Images'][0]
    if image['State'] != 'available' or image['PlatformDetails'] != block['InstancePlatform']:
        raise ValueError('GPU AMI platform does not match the Capacity Block')
    if block['State'] not in ('scheduled', 'active'):
        raise ValueError('Capacity Block is not confirmed and usable: ' + block['State'])
    if block['EndDate'] <= block['StartDate'] or time.time() >= block['EndDate'].timestamp() - BLOCK_END_MARGIN_SECONDS:
        raise ValueError('Capacity Block usable window has ended or is invalid')
    return block


def verify_worker():
    """Check a new or recovered worker before issuing any host commands."""
    item = infra.aws('ec2').describe_instances(
        InstanceIds=[state['outputs']['InstanceId']])['Reservations'][0]['Instances'][0]
    source = configured_source(state)
    if item['InstanceType'] != state['instance_type'] or item['SubnetId'] != state['subnet_id']:
        raise ValueError('Existing worker does not match the saved deployment')
    if source['type'] == 'capacity_block':
        terms = state['capacity_block']
        if (item.get('InstanceLifecycle') != 'capacity-block' or
                item.get('CapacityReservationId') != source['reservation_id'] or
                item['Placement']['AvailabilityZone'] != terms['AvailabilityZone']):
            raise ValueError('Worker did not launch into the selected Capacity Block')
    elif item.get('InstanceLifecycle') is not None:
        raise ValueError('Worker is not an On-Demand instance')
    if item['State']['Name'] != 'running':
        raise ValueError('Worker is not running; preserve the deployment for recovery')
    if time.time() >= datetime.fromisoformat(state['deadline']).replace(tzinfo=timezone.utc).timestamp():
        raise ValueError('Saved infrastructure deadline has elapsed')


def up(instance_type, snapshot, lifetime_hours=None, root_volume_size=500, model_volume_size=600,
       budget_seconds=86400, subnet_id=None, cpu_only=False, gpu_source=None, block=None):
    if not math.isfinite(budget_seconds) or budget_seconds <= 0:
        raise ValueError("Budget must be finite and positive")
    if lifetime_hours is None:
        lifetime_hours = budget_seconds / 3600 * 1.5
    if not math.isfinite(lifetime_hours) or lifetime_hours <= 0:
        raise ValueError("lifetime-hours must be finite and positive")
    source = configured_source({'gpu_source': gpu_source if gpu_source is not None else {'type': 'on_demand'}})
    deadline = datetime.now(timezone.utc) + timedelta(hours=lifetime_hours)
    if source['type'] == 'capacity_block':
        if cpu_only or not block or block['CapacityReservationId'] != source['reservation_id']:
            raise ValueError('Capacity Block launch requires its validated GPU reservation')
        if block['State'] != 'active' or time.time() < block['StartDate'].timestamp():
            raise ValueError('Capacity Block has not opened')
        deadline = min(deadline, block['EndDate'] - timedelta(seconds=BLOCK_END_MARGIN_SECONDS))
        if deadline.timestamp() <= time.time():
            raise ValueError('Capacity Block usable window has ended')
    elif block is not None:
        raise ValueError('On-Demand launches cannot target a Capacity Block')
    if infra.REGION not in GPU_AMIS:
        raise ValueError('Select a region with a verified GPU AMI')
    if (instance_type == 'm7i.4xlarge') != cpu_only:
        raise ValueError('CPU preparation requires m7i.4xlarge and --cpu-only together')
    if not snapshot and not cpu_only:
        raise ValueError('Runtime requires an explicit company-owned snapshot')
    ec2 = infra.aws('ec2')
    if snapshot:
        snapshot_source = ec2.describe_snapshots(SnapshotIds=[snapshot])['Snapshots'][0]
        if snapshot_source['OwnerId'] != base['Account'] or snapshot_source['State'] != 'completed':
            raise ValueError('Snapshot must be completed and owned by the selected account')
        if model_volume_size < snapshot_source['VolumeSize']:
            raise ValueError('Model disk cannot be smaller than the snapshot')
    if infra.stack(STACK):
        raise ValueError('Campaign stack already exists; use install or down')
    subnet = ec2.describe_subnets(SubnetIds=[subnet_id or base['SubnetId']])['Subnets'][0]
    primary = ec2.describe_subnets(SubnetIds=[base['SubnetId']])['Subnets'][0]
    if subnet['VpcId'] != primary['VpcId']:
        raise ValueError('Campaign subnet must share the controller VPC')
    if block and subnet['AvailabilityZone'] != block['AvailabilityZone']:
        raise ValueError('Campaign subnet must be in the Capacity Block AZ')
    params = {'ImageId':GPU_AMIS[infra.REGION], 'InstanceType':instance_type, 'AvailabilityZone':subnet['AvailabilityZone'],
        'SubnetId':subnet['SubnetId'], 'SecurityGroupId':base['SecurityGroupId'], 'VpcId':subnet['VpcId'],
        'WorkerProfile':base['WorkerProfile'], 'SnapshotId':snapshot or '',
        'RootVolumeSize':str(root_volume_size), 'ModelVolumeSize':str(model_volume_size),
        'Bootstrap':f'''#!/bin/bash
remaining=$(( {int(deadline.timestamp())} - $(date +%s) ))
if [ "$remaining" -le 0 ]; then shutdown -h now; else shutdown -h +$(( (remaining + 59) / 60 )); fi
''',
        'Deadline':deadline.strftime('%Y-%m-%dT%H:%M:%S'),
        'CapacityReservationId':source.get('reservation_id', '')}
    # Save ownership before waiting, so failed setup can still be cleaned up.
    state.clear()  # A new deployment must not inherit prior validation/cleanup claims.
    state.update(account=base['Account'], region=infra.REGION, deadline=params['Deadline'], snapshot=snapshot,
                 instance_type=instance_type, cpu_only=cpu_only, subnet_id=subnet['SubnetId'], gpu_source=source)
    if base.get('Deployment'):
        state['deployment'] = base['Deployment']
    if block:
        state['capacity_block'] = capacity_terms(block)
    save(state)
    state['outputs'] = infra.apply(STACK, 'campaign.yaml', params)
    save(state)
    verify_worker()
    if snapshot:
        restore()
    else:
        script = 'export FORMAT_MODEL_VOLUME=1 MODEL_VOLUME_ID=' + shlex.quote(state['outputs']['ModelVolumeId']) + '\n'
        script += (ROOT / 'infra/image/snapshot/mount.sh').read_text()
        state['mount_command'] = send(state['outputs']['InstanceId'], script, 900)
        save(state)
        await_command(state['outputs']['InstanceId'], state['mount_command'])
        state['model_mounted'] = True
        save(state)


def restore():
    """Resume installation on an already acquired instance; never acquire another."""
    instance = state['outputs']['InstanceId']
    if state.get('restore_verified'):
        install()
        return
    script = 'export MODEL_VOLUME_ID=' + shlex.quote(state['outputs']['ModelVolumeId']) + '\n'
    script += (ROOT / 'infra/image/snapshot/mount.sh').read_text()
    script += '\ncd /opt/open-binder-design-models\nif [ -f suite-assets.sha256 ]; then export SNAPSHOT_MANIFEST=suite-assets.sha256; fi\npython3 - <<\'VERIFY\'\n' + (ROOT / 'infra/image/snapshot/verify.py').read_text() + '\nVERIFY\n'
    script += 'for archive in images/*.tar; do docker load -i "$archive"; done\n'
    # BuildKit lease records on the snapshot refer to the old host's image
    # store. Discard unused build cache after loading the portable images.
    script += 'if [ ! -f runtime-assets.json ]; then docker builder prune --force --all; fi\n'
    if not state.get('cpu_only'):
        script += 'nvidia-smi\n'
    if not state.get('prepare_command'):
        state['prepare_command'] = send(instance, script, 5400)
        save(state)
    print('Model restore submitted:', state['prepare_command'], flush=True)
    await_command(instance, state['prepare_command'])
    state['restore_verified'] = True
    save(state)
    install()


def install():
    instance = state['outputs']['InstanceId']
    if state.get('prepare_command'):
        await_command(instance, state['prepare_command'])
    key = bundle()
    state['bundle'] = key
    save(state)
    script = (ROOT / 'infra/image/build/package_guard.sh').read_text() + f'''\nmkdir -p /opt/open-binder-design/project
aws s3 cp --only-show-errors s3://{base['Bucket']}/{key} /tmp/campaign.tar.gz
tar -xzf /tmp/campaign.tar.gz -C /opt/open-binder-design/project
cd /opt/open-binder-design/project
python3 -m infra.runtime.source /tmp/campaign.tar.gz --bucket {shlex.quote(base['Bucket'])}
export OPEN_BINDER_DESIGN_BASE={shlex.quote(json.dumps(base))}
export CONFIG_KEY={shlex.quote('jobs/campaign-integration/' + instance + '/sandbox.json')}
bash /opt/open-binder-design/project/infra/runtime/install.sh
bash /opt/open-binder-design/project/infra/runtime/services.sh workspace
'''
    command = send(instance, script)
    state['install_command'] = command
    save(state)
    await_command(instance, command)
    cpu = base['ControllerInstanceId']
    cpu_state = infra.aws('ec2').describe_instances(InstanceIds=[cpu])['Reservations'][0]['Instances'][0]['State']['Name']
    if cpu_state == 'stopping':
        infra.aws('ec2').get_waiter('instance_stopped').wait(InstanceIds=[cpu])
        cpu_state = 'stopped'
    if cpu_state == 'stopped':
        infra.aws('ec2').start_instances(InstanceIds=[cpu])
    infra.wait_ssm(cpu)
    config_key = 'jobs/campaign-integration/' + instance + '/sandbox.json'
    script = (ROOT / 'infra/image/build/package_guard.sh').read_text() + f'''\nfor attempt in $(seq 1 120); do
    [ -f /opt/open-binder-design/controller.ready ] && break
    sleep 5
done
test -f /opt/open-binder-design/controller.ready
# This operator-only installation precedes ownership of the next run. Stop old
# services before replacing source; their saved records are preserved at handoff.
if systemctl cat open-binder-design-lifecycle.service >/dev/null 2>&1; then systemctl stop open-binder-design-lifecycle.service; fi
systemctl stop 'open-binder-design-campaign@*' 'open-binder-design-evaluation@*'
if systemctl cat open-binder-design-evaluation-queue.service >/dev/null 2>&1; then systemctl stop open-binder-design-evaluation-queue.service; fi
cd /opt/open-binder-design/project
aws s3 cp --only-show-errors s3://{base['Bucket']}/{key} /tmp/campaign.tar.gz
tar -xzf /tmp/campaign.tar.gz
python3 -m infra.runtime.source /tmp/campaign.tar.gz --bucket {shlex.quote(base['Bucket'])}
sfw /opt/open-binder-design/venv/bin/pip install -c infra/image/controller-constraints.txt -e . >/tmp/campaign-pip.log
aws s3 cp --only-show-errors s3://{base['Bucket']}/{config_key} .open-binder-design/sandbox.json
python3 - <<'BASE'
import base64,pathlib
pathlib.Path('.open-binder-design/aws.json').write_bytes(base64.b64decode('{base64.b64encode(json.dumps(base).encode()).decode()}'))
BASE
chown -R open-binder-design:open-binder-design /opt/open-binder-design/project
chmod 600 .open-binder-design/sandbox.json
bash infra/runtime/services.sh controller
'''
    state['controller_install_command'] = send(cpu, script, 600)
    save(state)
    await_command(cpu, state['controller_install_command'])
    state['installed'] = True
    save(state)
    print('Remote workspace and CPU controller installed', flush=True)


def supervised(args):
    if not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', args.thread): raise ValueError('Invalid thread')
    unit='open-binder-design-campaign@'+args.thread
    if args.operation=='start':
        if state.get('cpu_only') and not args.infrastructure_test:
            raise ValueError('CPU preparation deployment cannot start a scientific campaign')
        budget=86400 if args.budget is None else args.budget
        if not math.isfinite(budget) or budget<=0:raise ValueError('Budget must be finite and positive')
        guard=datetime.fromisoformat(state['deadline']).replace(tzinfo=timezone.utc).timestamp()
        cutoff = getattr(args, 'archive_only_at', None)
        reserve = getattr(args, 'archival_reserve_seconds', 7200)
        if type(reserve) is not int or reserve < 3600:
            raise ValueError('Archival reserve must be at least 3600 seconds')
        required_end = time.time()+budget+300 if cutoff is None else cutoff+reserve
        if cutoff is not None and cutoff <= time.time():
            raise ValueError('Archival-only cutoff has already passed')
        if required_end>guard:
            raise ValueError('Compute guard is too short for this campaign budget plus five minutes for archival; provision/re-arm sufficient lifetime before starting')
        preflight="cd /opt/open-binder-design/project\n/opt/open-binder-design/service-venv/bin/python - <<'READY'\nimport sys\nfrom infra.runtime.sandbox import preparation_active\nif preparation_active():raise ValueError('Model preparation is active; start after installation completes')\nREADY"
        await_command(state['outputs']['InstanceId'],send(state['outputs']['InstanceId'],preflight,120))
        if not args.infrastructure_test:
            await_command(state['outputs']['InstanceId'], send(state['outputs']['InstanceId'],
                'cd /opt/open-binder-design/project\npython3 -m infra.runtime.readiness', 120))
        config=dict(thread=args.thread,
            budget_seconds=budget,max_steps=args.max_steps,continuations=args.continuations,
            require_full_budget=not args.infrastructure_test)
        if args.num_designs is not None:
            config['num_designs'] = args.num_designs
        if args.brief_file:
            config['prompt_sections']=tomllib.loads(Path(args.brief_file).read_text(encoding='utf-8'))
        encoded=base64.b64encode(json.dumps(config).encode()).decode()
        script=f"""cd /opt/open-binder-design/project
python3 - <<'CONFIG'
import base64,json,pathlib
p=pathlib.Path('.open-binder-design/supervisors/{args.thread}/config.json')
p.parent.mkdir(parents=True,exist_ok=True)
data=base64.b64decode('{encoded}')
if p.exists() and json.loads(p.read_bytes())!=json.loads(data):raise ValueError('Immutable campaign config')
p.write_bytes(data);p.chmod(0o600)
CONFIG
chown -R open-binder-design:open-binder-design .open-binder-design/supervisors/{args.thread}
systemctl enable --now {unit}
"""
    elif args.operation=='stop':
        script=f"""systemctl disable --now {unit}
cd /opt/open-binder-design/project
runuser -u open-binder-design -- /opt/open-binder-design/venv/bin/python - <<'STOP'
import json,time
from agent.controller import STATE_DIR
from agent.sandbox import configured_sandbox
from agent.supervisor import save
backend=configured_sandbox(STATE_DIR,'{args.thread}')
archive=backend.call('finalize')
p=STATE_DIR/'supervisors'/'{args.thread}'/'status.json'
state=json.loads(p.read_text());state.update(status='failed',archive=archive,updated_at=time.time())
state['events'].append(dict(time=time.time(),kind='operator_stop'))
save(p,state);print('Campaign stopped and archived:',archive['artifact'])
STOP
"""
    else:
        script=f"systemctl status {unit} --no-pager || true\ncat /opt/open-binder-design/project/.open-binder-design/supervisors/{args.thread}/status.json"
    await_command(base['ControllerInstanceId'],send(base['ControllerInstanceId'],script,600 if args.operation=='stop' else 120))


def check(attempt=None):
    cpu = base['ControllerInstanceId']
    key = str(attempt or state['bundle'])
    checks = state.setdefault('readiness_checks', {}).setdefault(key, {})
    for phase in ('protocol', 'recovery-start', 'restart-worker', 'recovery-finish', 'controller-deadline'):
        instance = state['outputs']['InstanceId'] if phase == 'restart-worker' else cpu
        script = ('systemctl restart open-binder-design-sandbox\nsleep 3\nsystemctl is-active open-binder-design-sandbox'
                  if phase == 'restart-worker' else
                  'cd /opt/open-binder-design/project\nrunuser -u open-binder-design -- /opt/open-binder-design/venv/bin/python -m infra.checks.readiness.sandbox ' + phase)
        if phase not in checks:
            if checks.get(phase + '_requested'):
                raise RuntimeError('Uncertain readiness command; inspect before replay: ' + phase)
            checks[phase + '_requested'] = True; save(state)
            checks[phase] = send(instance, script, 600); save(state)
        command = checks[phase]
        print('Integration check:', phase, flush=True)
        await_command(instance, command)
    evidence_key = 'jobs/campaign-integration/' + state['outputs']['InstanceId'] + '/controller-checks.json'
    script = 'aws s3 cp --only-show-errors /opt/open-binder-design/project/.open-binder-design/campaign-checks.json s3://' + base['Bucket'] + '/' + evidence_key
    await_command(cpu, send(cpu, script, 60))
    state['checks_s3'] = 's3://' + base['Bucket'] + '/' + evidence_key
    save(state)


def archive_worker():
    """Quiesce the host and upload its final evidence; keep its disk mounted for recovery."""
    instance = state['outputs']['InstanceId']
    current = infra.aws('ec2').describe_instances(InstanceIds=[instance])['Reservations'][0]['Instances'][0]
    if current['State']['Name'] != 'running':
        raise RuntimeError('Worker is unavailable for final archival; retain stack and disks')
    script = '''systemctl stop open-binder-design-archive.timer open-binder-design-archive.service open-binder-design-sandbox
 timeout 60 bash -o pipefail -c 'docker ps -q --filter label=open-binder-design.campaign | xargs -r docker stop -t 1'
cd /opt/open-binder-design/project
/opt/open-binder-design/service-venv/bin/python -m infra.runtime.archive --verify
sync
'''
    # Compression, upload and full readback exceeded fifteen minutes for the
    # previous 17.6 GB workspace. The original infrastructure guards still bound
    # the host independently of this command.
    cid = send(instance, script, 3600)
    state['final_archive_command'] = cid
    save(state)
    await_command(instance, cid)
    result = infra.aws('ssm').get_command_invocation(InstanceId=instance, CommandId=cid)
    receipt = json.loads(result['StandardOutputContent'].strip().splitlines()[-1])
    from infra.aws.lifecycle import verify_archive
    verify_archive(receipt)
    state['workspace_archive'] = receipt
    save(state)
    return receipt


def down():
    existing = infra.stack(STACK)
    if existing and existing['StackStatus'] == 'ROLLBACK_COMPLETE' and not state.get('outputs'):
        cfn = infra.aws('cloudformation')
        resources = cfn.list_stack_resources(StackName=existing['StackId'])['StackResourceSummaries']
        if resources:
            raise ValueError('Failed acquisition has resource records; inspect and preserve them before cleanup')
        evidence = dict(acquisition=state, stack=existing,
            events=cfn.describe_stack_events(StackName=existing['StackId'])['StackEvents'])
        frozen = STATE.with_name('shakeout.json')
        if frozen.exists():
            evidence['experiment'] = json.loads(frozen.read_text())
        data = (json.dumps(evidence, indent=2, default=str) + '\n').encode()
        digest = hashlib.sha256(data).hexdigest()
        key = 'jobs/failed-acquisitions/' + digest + '.json'
        s3 = infra.aws('s3')
        try:
            s3.put_object(Bucket=base['Bucket'], Key=key, Body=data, IfNoneMatch='*')
        except ClientError as exc:
            if exc.response['Error']['Code'] not in ('PreconditionFailed', '412'):
                raise
        with s3.get_object(Bucket=base['Bucket'], Key=key)['Body'] as body:
            if hashlib.sha256(body.read()).hexdigest() != digest:
                raise ValueError('Failed-acquisition evidence readback mismatch')
        state['failed_acquisition_archive'] = dict(artifact='s3://' + base['Bucket'] + '/' + key, sha256=digest)
        save(state)
        cfn.delete_stack(StackName=existing['StackId'])
        infra.wait_stack(STACK, delete=True)
        existing = None
    if existing is None:
        stop_instances([base['ControllerInstanceId']])
        infra.aws('ec2').get_waiter('instance_stopped').wait(InstanceIds=[base['ControllerInstanceId']])
        state['cleanup_verified'] = True
        save(state)
        return
    try:
        archive_worker()
    except Exception:
        stop_instances([state['outputs']['InstanceId'], base['ControllerInstanceId']])
        raise
    try:
        infra.aws('cloudformation').delete_stack(StackName=STACK)
        infra.wait_stack(STACK, delete=True)
    finally:
        stop_instances([base['ControllerInstanceId']])
        infra.aws('ec2').get_waiter('instance_stopped').wait(InstanceIds=[base['ControllerInstanceId']], WaiterConfig={'Delay':5,'MaxAttempts':120})
    state['cleanup_verified'] = True
    save(state)
    print('GPU stack deleted; controller stopped; artifacts retained in S3', flush=True)


def stop_instances(ids):
    """Block expiry may already have terminated the GPU; still stop the CPU."""
    ec2 = infra.aws('ec2')
    live = []
    for instance in ids:
        try:
            item = ec2.describe_instances(InstanceIds=[instance])['Reservations'][0]['Instances'][0]
        except ClientError as exc:
            if exc.response['Error']['Code'] == 'InvalidInstanceID.NotFound':
                continue
            raise
        if item['State']['Name'] in ('pending', 'running'):
            live.append(instance)
    if live:
        ec2.stop_instances(InstanceIds=live)
