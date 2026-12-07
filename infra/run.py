"""Run one Open Binder Design experiment: preflight, configure, advance, status, refresh, down.

Only advance acquires GPU capacity. It resumes the saved phase under a single-run lock.
"""
import argparse
import base64
import hashlib
from datetime import datetime, timezone
import fcntl
import json
from pathlib import Path
import sys

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import shlex
import subprocess
import time
from types import SimpleNamespace

from infra.aws import campaign
from infra.aws.tracing import project_intent, reserve_project, require_project
from agent.supervisor import transient
from agent.sandbox import validate_campaign_end

ROOT = campaign.ROOT
HOSTED = False
from infra.inputs.config import PLAN as PLAN
from infra.inputs.config import load_plan, evaluation_policy, gpu_source, deployment_dir, deployment_id, archive_only_at, archival_reserve_seconds, admission_seconds as required_seconds, evaluation_reserve
from infra.aws.bundle import fingerprint
# CloudFormation can wrap EC2's capacity error as GeneralServiceException and
# retain only this message, dropping the original InsufficientInstanceCapacity code.
CAPACITY_ERRORS = ('InsufficientInstanceCapacity', 'Insufficient capacity',
                   'We currently do not have sufficient ')


def save(state):
    temp = STATE.with_suffix('.tmp')
    temp.write_text(json.dumps(state, indent=2) + '\n')
    temp.replace(STATE)
    if state.get('lifecycle') and HOSTED:
        from infra.aws.lifecycle import publish
        publish(state)


def configure(snapshot, validation_only=False):
    if validation_only and plan.get('evaluation_queue'):
        raise ValueError('Evaluation queues are scientific runs, not validation-only controls')
    settings = bedrock_check()
    if campaign.infra.stack(campaign.STACK):
        raise ValueError('Clean up the CPU preparation deployment before configuring capacity acquisition')
    if STATE.exists():
        state = json.loads(STATE.read_text())
        if (state['snapshot'] == snapshot and state['plan_sha256'] == fingerprint(plan)
                and state.get('validation_only', False) == validation_only):
            reserve_project(state, settings, save)
            if plan.get('evaluation_queue'):
                from infra.aws.evaluations import stage_queue
                stage_queue(state, campaign.infra.aws('s3'), campaign.base['Bucket'], save)
            if state.get('tracing_project'):
                campaign.base['TracingProject'] = state['tracing_project']
            print('Already configured:', state['phase']); return
        raise ValueError('An experiment is already configured; preserve its state before defining another run')
    source = campaign.infra.aws('ec2').describe_snapshots(SnapshotIds=[snapshot])['Snapshots'][0]
    tags = {t['Key']: t['Value'] for t in source.get('Tags', [])}
    if source['OwnerId'] != plan['account'] or source['State'] != 'completed' or tags.get('CPURestoreVerified') != 'true':
        raise ValueError('Configure only a completed company snapshot with verified CPU restoration')
    prepared = json.loads((STATE.parent / 'subnets.json').read_text())
    available = campaign.infra.aws('ec2').describe_subnets(SubnetIds=prepared)['Subnets']
    by_zone = {item['AvailabilityZone']: item['SubnetId'] for item in available}
    source = gpu_source(plan)
    block = (campaign.capacity_block(source, plan['instance_type'], plan['availability_zones'])
             if source['type'] == 'capacity_block' else None)
    zones = [block['AvailabilityZone']] if block else plan['availability_zones']
    if not set(zones) <= by_zone.keys():
        raise ValueError('Prepare networking for every selected availability zone first')
    subnets = [by_zone[zone] for zone in zones]
    state = {'phase': 'waiting', 'plan_sha256': fingerprint(plan), 'plan': plan,
             'snapshot': snapshot, 'subnets': subnets, 'attempts': [], 'configured_at': time.time()}
    if not validation_only and not plan.get('archive_only_at'):
        state['portable_evaluation'] = True
    if validation_only:
        if source['type'] != 'on_demand':
            raise ValueError('Validation-only acquisition requires On-Demand capacity')
        state['validation_only'] = True
    if block:
        state['capacity_block'] = campaign.capacity_terms(block)
    state['tracing_project'] = project_intent(plan, state['configured_at'])
    save(state)
    reserve_project(state, settings, save)
    campaign.base['TracingProject'] = state['tracing_project']
    if plan.get('evaluation_queue'):
        from infra.aws.evaluations import stage_queue
        stage_queue(state, campaign.infra.aws('s3'), campaign.base['Bucket'], save)
    print('Configured ' + ('one validation-only infrastructure control' if validation_only else 'one future campaign')
          + '; polling remains disabled')


def bedrock_check():
    secret = campaign.infra.aws('secretsmanager').get_secret_value(SecretId=campaign.base['ControllerSecretArn'])
    settings = json.loads(secret['SecretString'])
    if plan.get('evaluation_queue'):
        return settings  # Tracing credentials only; evaluation makes no Bedrock calls.
    expected = {'BEDROCK_MODEL_ID': plan['model'],
                'BEDROCK_REGION': plan['bedrock_region']}
    if any(settings.get(key) != value for key, value in expected.items()):
        raise ValueError('Controller Bedrock model/region does not match the frozen plan')
    return settings


def remote_status(instance, command):
    try:
        result = campaign.infra.aws('ssm').get_command_invocation(InstanceId=instance, CommandId=command)
    except campaign.infra.aws('ssm').exceptions.InvocationDoesNotExist:
        return None
    if result['Status'] in ('Pending', 'InProgress', 'Delayed'):
        return None
    if result['Status'] != 'Success':
        raise RuntimeError(result['Status'] + ': ' + result.get('StandardErrorContent', '')[-2000:])
    return result.get('StandardOutputContent', '')


def controller_json(path, unit=None):
    if HOSTED:
        # Evaluation status embeds predictor logs and routinely exceeds SSM's
        # 24 KB inline stdout limit. The hosted owner already has the full file.
        target = ROOT / '.open-binder-design' / path
        if unit:
            if subprocess.run(['systemctl', 'is-failed', '--quiet', unit]).returncode == 0:
                raise RuntimeError('Service failed: ' + unit)
            if not target.exists():
                subprocess.run(['systemctl', 'is-active', '--quiet', unit], check=True)
                return None
        return json.loads(target.read_text())
    filename = shlex.quote('/opt/open-binder-design/project/.open-binder-design/' + path)
    command = 'cat ' + filename
    if unit:
        command = f'''if systemctl is-failed --quiet {shlex.quote(unit)}; then echo "Service failed" >&2; exit 1; fi
if [ ! -f {filename} ]; then
    systemctl is-active --quiet {shlex.quote(unit)}
    echo null
else
    cat {filename}
fi'''
    cpu = campaign.base['ControllerInstanceId']
    cid = campaign.send(cpu, command, 60)
    campaign.await_command(cpu, cid)
    return json.loads(remote_status(cpu, cid))


def acquire(state):
    require_project(state)
    if plan.get('evaluation_queue') and (not state.get('evaluation_inputs_archive')
            or not all(e.get('staged') for e in state.get('evaluation_entries', []))):
        raise ValueError('Configure/stage the complete evaluation queue before acquiring capacity')
    if plan.get('evaluation_queue'):
        from infra.runtime.evaluation import request as requests
        for entry in state['evaluation_entries']:
            bucket, _ = requests.location(entry['request_ref'])
            current, _ = requests.ownership(campaign.infra.aws('s3'), bucket, entry['request'])
            if current != entry['claim']:
                raise ValueError('Evaluation ownership changed before acquisition')
    source = gpu_source(plan)
    existing = campaign.infra.stack(campaign.STACK)
    if existing:
        # A crash after CloudFormation acquired capacity must resume that instance.
        if state.get('acquiring_subnet') is None or campaign.state.get('cpu_only'):
            raise ValueError('Another campaign/preparation stack exists; do not launch or replace it')
        if gpu_source(campaign.state) != source or campaign.state.get('capacity_block') != state.get('capacity_block'):
            raise ValueError('Existing deployment uses another GPU source or reservation; preserve it for recovery')
        if existing['StackStatus'].endswith('IN_PROGRESS'):
            return
        if existing['StackStatus'] == 'CREATE_COMPLETE':
            campaign.state['outputs'] = {x['OutputKey']: x['OutputValue'] for x in existing['Outputs']}
            campaign.save(campaign.state)
            campaign.verify_worker()
            campaign.restore()
            state['phase'] = 'acquired'; save(state); return
        events = campaign.infra.aws('cloudformation').describe_stack_events(StackName=campaign.STACK)['StackEvents']
        reasons = '\n'.join(e.get('ResourceStatusReason', '') for e in events if e['ResourceStatus'].endswith('FAILED'))
        if not any(code in reasons for code in CAPACITY_ERRORS):
            raise RuntimeError('Failed deployment needs inspection: ' + reasons[-2000:])
        campaign.infra.aws('cloudformation').delete_stack(StackName=campaign.STACK)
        campaign.infra.wait_stack(campaign.STACK, delete=True)
    block = None
    if source['type'] == 'capacity_block':
        block = campaign.capacity_block(source, plan['instance_type'], plan['availability_zones'])
        if campaign.capacity_terms(block) != state.get('capacity_block'):
            raise ValueError('Frozen Capacity Block terms changed; review before launching')
        if time.time() < block['StartDate'].timestamp() or block['State'] == 'scheduled':
            print('Waiting for Capacity Block to become active:', block['StartDate'].isoformat())
            return
        now = time.time()
        required = admission_seconds(now)
        remaining = min(plan['instance_lifetime_hours'] * 3600,
                        block['EndDate'].timestamp() - campaign.BLOCK_END_MARGIN_SECONDS - now)
        if remaining < required:
            raise ValueError('Insufficient Capacity Block time for search, evaluation and archival')
        if block['AvailableInstanceCount'] < 1:
            print('Capacity Block has no free instance slot; no fallback or duplicate launch')
            return
    for subnet in state['subnets']:
        state['acquiring_subnet'] = subnet
        save(state)
        try:
            campaign.up(plan['instance_type'], state['snapshot'], lifetime_hours=plan['instance_lifetime_hours'],
                        budget_seconds=plan['design_budget_seconds'], subnet_id=subnet,
                        gpu_source=source, block=block)
        except RuntimeError as exc:
            if not any(code in str(exc) for code in CAPACITY_ERRORS):
                raise
            state['attempts'].append({'time': time.time(), 'subnet': subnet, 'result': 'InsufficientInstanceCapacity'})
            save(state)
            campaign.infra.aws('cloudformation').delete_stack(StackName=campaign.STACK)
            campaign.infra.wait_stack(campaign.STACK, delete=True)
            continue
        state['phase'] = 'acquired'; save(state); return
    state.pop('acquiring_subnet', None)
    save(state)
    print('No ' + source['type'] + ' ' + plan['instance_type'] + ' capacity; one bounded pass completed')


def admission_seconds(now=None):
    return required_seconds(plan, now)


def archive_only(state):
    """Hosted cutoff uses the same quiescence/archive stages as archive-incomplete."""
    if not HOSTED or archive_only_at(plan) is None:
        raise ValueError('Scheduled early archival requires its frozen AWS-owned plan')
    from infra.runtime import incomplete
    from infra.aws.lifecycle import request_finish
    settings = dict(owner=state['lifecycle'], plan=plan, plan_sha256=state['plan_sha256'],
        thread=plan['thread'], reason='Reservation-limited trajectory test; final evaluation intentionally skipped',
        requested_at=state.get('incomplete', {}).get('requested_at', time.time()),
        deadline=datetime.fromisoformat(campaign.state['deadline']).replace(tzinfo=timezone.utc).timestamp())
    if state['phase'] == 'search':
        if archive_only_at(plan) + archival_reserve_seconds(plan) > settings['deadline']:
            raise ValueError('Frozen archival reserve exceeds the infrastructure guard')
        if time.time() + 1200 >= settings['deadline']:
            raise ValueError('Insufficient remaining time for early archival; retain disks')
        # This process owns shakeout.lock; do not stop its parent lifecycle service.
        state.update(incomplete.stop_controller(settings, hosted=True))
        save(state)
        return
    settings['stopped'] = {'incomplete': state['incomplete']}
    worker = state['lifecycle']['worker']
    if not state.get('incomplete_worker_command'):
        if state.get('incomplete_worker_requested_at'):
            raise ValueError('Uncertain early-archive submission; inspect saved request before continuing')
        timeout = min(7200, int(settings['deadline'] - time.time() - 1200))
        if timeout < 1:
            raise ValueError('Insufficient remaining time for worker archival; retain disks')
        encoded = base64.b64encode(json.dumps(settings).encode()).decode()
        script = ('cd /opt/open-binder-design/project\nPYTHONPATH=. /opt/open-binder-design/service-venv/bin/python '
                  '-m infra.runtime.incomplete worker ' + shlex.quote(encoded))
        state['incomplete_worker_requested_at'] = time.time(); save(state)
        # Avoid transport replay: an uncertain submission is fenced by the saved request.
        from botocore.config import Config
        dispatch = campaign.infra.SESSION.client('ssm', config=Config(
            connect_timeout=10, read_timeout=30, retries={'max_attempts': 0}))
        result = dispatch.send_command(InstanceIds=[worker], DocumentName='AWS-RunShellScript',
            Parameters={'commands':['set -eu\n' + script],
                        'executionTimeout':[str(timeout)]},
            OutputS3BucketName=state['lifecycle']['bucket'],
            OutputS3KeyPrefix=state['lifecycle']['prefix'] + '/incomplete/commands')
        state['incomplete_worker_command'] = result['Command']['CommandId']; save(state)
        return
    if remote_status(worker, state['incomplete_worker_command']) is None:
        print('Archiving early submission and complete workspace'); return
    with campaign.infra.aws('s3').get_object(Bucket=state['lifecycle']['bucket'],
            Key=state['lifecycle']['prefix'] + '/incomplete/worker.json')['Body'] as body:
        settings['worker'] = json.loads(body.read())
    if not state.get('controller_archive'):
        state.update(incomplete.archive_controller(settings, hosted=True))
        save(state)
    request_finish(state, 'incomplete'); save(state)


def advance(state):
    phase = state['phase']
    if phase in ('finished', 'failed'):
        if state.get('stop_pending'):
            stop_compute(state)
        print('Terminal experiment:', phase); return
    if phase == 'finalizing':
        print('Independent AWS finalization owns cleanup'); return
    if phase == 'waiting':
        acquire(state); return
    gpu = campaign.state['outputs']['InstanceId']
    cpu = campaign.base['ControllerInstanceId']
    thread = plan['thread']
    if phase != 'cleanup' and time.time() >= datetime.fromisoformat(campaign.state['deadline']).replace(tzinfo=timezone.utc).timestamp():
        raise ValueError('Infrastructure deadline elapsed; preserve disks and prior evidence')
    cutoff = archive_only_at(plan)
    if phase == 'archiving-incomplete' or (phase == 'search' and cutoff is not None and time.time() >= cutoff):
        archive_only(state); return
    if phase == 'acquired':
        # Stable across retained readiness recovery, unique to this scientific run/acquisition.
        scope = hashlib.sha256(json.dumps({'thread': thread, 'configured_at': state['configured_at'],
            'outputs': campaign.state['outputs'], 'deadline': campaign.state['deadline'],
            'snapshot': state['snapshot']}, sort_keys=True).encode()).hexdigest()
        if state.get('readiness_scope', scope) != scope:
            raise ValueError('Readiness acquisition identity changed')
        state['readiness_scope'] = scope; save(state)
        if not state.get('readiness_begin_command'):
            state['readiness_begin_command'] = campaign.send(gpu,
                'cd /opt/open-binder-design/project\npython3 -m infra.runtime.readiness --begin ' + scope, 120)
            save(state)
        campaign.await_command(gpu, state['readiness_begin_command'])
        # Catch filesystem, Docker first-use and job-state failures before inference.
        campaign.check(attempt=state.get('lifecycle', {}).get('id', scope))
        if plan.get('evaluation_queue'):
            # Exact per-target predictor/CPU gates run inside the queue service
            # before each attempt clock. No design toolkit or design agent runs.
            start_evaluation_queue(state)
            return
        script = ('cd /opt/open-binder-design/project\npython3 -m infra.checks.readiness.models ' +
                  shlex.join(list(json.loads((ROOT / 'infra/image/build/suite.json').read_text())['models'])) +
                  '\npython3 -m infra.runtime.register\nsystemctl restart open-binder-design-sandbox')
        state['validation_command'] = campaign.send(gpu, script, plan['validation_timeout_seconds'])
        state['phase'] = 'validating'; save(state); return
    if phase == 'validating':
        if remote_status(gpu, state['validation_command']) is None:
            print('GPU validation is still running'); return
        if not state.get('native_context_command'):
            state['native_context_command'] = campaign.send(gpu,
                'cd /opt/open-binder-design/project\npython3 -m infra.runtime.readiness --native-context', 120)
            save(state)
        output = remote_status(gpu, state['native_context_command'])
        if output is None:
            return
        # Three exact five-seed batches replace the separate stock baseline sweep.
        from infra.runtime.readiness import digest
        key = digest(json.loads(output))
        state['native_context'] = json.loads(output)
        probe = 'readiness-' + hashlib.sha256((thread + key).encode()).hexdigest()[:32]
        state['native_context_sha256'] = key
        state['native_evaluation_command'] = campaign.send(cpu,
            'cd /opt/open-binder-design/project\nrunuser -u open-binder-design -- /opt/open-binder-design/venv/bin/python '
            '-m infra.checks.readiness.native_evaluation --thread ' + probe + ' --context-sha256 ' + key, 5700)
        state['phase'] = 'validating-evaluation'; save(state); return
    if phase == 'validating-evaluation':
        output = remote_status(cpu, state['native_evaluation_command'])
        if output is None:
            print('Native evaluator readiness is still running'); return
        native = json.loads(output.strip().splitlines()[-1])
        if not native.get('passed') or native['context_sha256'] != state['native_context_sha256']:
            raise ValueError('Native evaluator context changed')
        if not state.get('readiness_record_command'):
            encoded = base64.b64encode(json.dumps(native).encode()).decode()
            state['readiness_record_command'] = campaign.send(gpu,
                'cd /opt/open-binder-design/project\npython3 -m infra.runtime.readiness --record-native ' + encoded, 120)
            save(state)
        if remote_status(gpu, state['readiness_record_command']) is None:
            return
        state['phase'] = 'ready'; save(state); return
    if phase == 'ready':
        if state.get('validation_only'):
            print('GPU and native evaluator validation passed; no scientific campaign started. Use down to archive and clean up.')
            return
        bedrock_check()
        guard = datetime.fromisoformat(campaign.state['deadline']).replace(tzinfo=timezone.utc).timestamp()
        now = time.time()
        required = admission_seconds(now)
        if now + required > guard:
            raise ValueError('Insufficient remaining infrastructure lifetime for search, evaluation and archival')
        args = SimpleNamespace(operation='start', thread=thread, budget=plan['design_budget_seconds'],
            num_designs=plan['num_designs'], max_steps=None, continuations=plan['continuations'],
            brief_file=str(ROOT / plan['brief_file']), infrastructure_test=False, archive_only_at=cutoff,
            archival_reserve_seconds=archival_reserve_seconds(plan))
        campaign.supervised(args)
        state['phase'] = 'search'; save(state); return
    if phase == 'search':
        status = controller_json(f'supervisors/{thread}/status.json', 'open-binder-design-campaign@' + thread)
        if status is None or status['status'] == 'running' or not status.get('archive'):
            print('Design search is running or finalizing'); return
        state['design_result'] = status
        if status['status'] == 'failed':
            raise RuntimeError('Design campaign failed; archive retained for diagnosis')
        timer = controller_json(f'timers/{thread}.json')
        deadline = timer['started_at'] + timer['budget_seconds']
        if timer['budget_seconds'] != plan['design_budget_seconds']:
            raise ValueError('Design budget differs from its immutable plan; retain evidence')
        receipt = status.get('campaign_end')
        if receipt or status['archive'].get('campaign_end'):
            validate_campaign_end(receipt, thread, timer['started_at'], timer['budget_seconds'])
            if (status['status'] != 'completed' or status['archive'].get('campaign_end') != receipt
                    or status['archive']['finalized_at'] < receipt['accepted_at']
                    or time.time() < receipt['accepted_at']):
                raise ValueError('Design termination does not match its frozen archive; retain evidence')
        elif time.time() < deadline or status['archive']['finalized_at'] < deadline:
            raise ValueError('Design finalized before its full immutable budget without an accepted termination; retain evidence')
        if cutoff is not None:
            archive_only(state); return
        if not state.get('portable_evaluation'):
            raise ValueError('Resume a frozen legacy run from its original source; import its terminal evaluation for continuation')
        from infra.runtime.evaluation.worker import freeze
        from infra.runtime.evaluation import request as requests
        s3 = campaign.infra.aws('s3')
        ref, request = freeze(state, plan, s3, campaign.base['Bucket'])
        state['evaluation_request'] = ref
        if plan.get('evaluation_mode', 'immediate') == 'deferred' or evaluation_pause_requested(state):
            state.update(evaluation_result={'status': 'pending', 'archive': ref},
                         outcome='design_complete_evaluation_pending', phase='cleanup')
            save(state)
            return
        owner = plan['thread'] + ':' + state['plan_sha256']
        claim = requests.claim(s3, campaign.base['Bucket'], request, owner)
        state['evaluation_entries'] = [dict(request=request, request_ref=ref, local_request_ref=ref,
                                            owner=owner, claim=claim, checkpoint=None, checkpoint_ref=None)]
        state['evaluation_inputs_archive'] = requests.put(s3, campaign.base['Bucket'],
            'jobs/evaluation-queues', requests.encoded(state['evaluation_entries']))
        start_evaluation_queue(state)
        return
    if phase == 'evaluation':
        if not state.get('portable_evaluation'):
            raise ValueError('Resume a frozen legacy run from its original source; import its terminal evaluation for continuation')
        if not state.get('evaluation_service_started'):
            start_evaluation_queue(state)
            return
        status_path = f'evaluation-queues/{thread}/status.json'
        try:
            status = controller_json(status_path, 'open-binder-design-evaluation-queue')
        except RuntimeError:
            journal = ROOT / '.open-binder-design' / status_path
            if HOSTED and plan.get('evaluation_queue') and journal.is_file():
                failure = json.loads(journal.read_text()).get('staging_failure')
                if failure and failure['lifecycle_id'] == state['lifecycle']['id']:
                    state['evaluation_staging_failure'] = failure
            raise
        if status is None or not status.get('archive'):
            print('Portable final evaluation is running'); return
        from infra.runtime.evaluation import request as requests
        state['evaluation_result'] = status
        archives = [state['evaluation_inputs_archive'], status['archive']]
        if not plan.get('evaluation_queue'):
            archives.insert(0, state['design_result']['archive'])
        for entry in state['evaluation_entries']:
            result = status['results'][entry['request']['id']]
            archive = result.get('archive') or entry['local_request_ref']
            checkpoint = (json.loads(requests.read(campaign.infra.aws('s3'), result['checkpoint']))
                          if result.get('checkpoint') else None)
            archives.extend([archive, checkpoint['archive'] if checkpoint else entry['local_request_ref']])
        state['evaluation_archives'] = archives
        state['outcome'] = ('evaluated' if all(r['status'] == 'completed' for r in status['results'].values())
                            else 'evaluation_pending')
        state['phase'] = 'cleanup'; save(state); return
    if phase == 'cleanup':
        from infra.aws.lifecycle import verify_archive, request_finish
        archives = state.get('evaluation_archives') or [state[key]['archive'] for key in ('design_result', 'evaluation_result')]
        for archive in archives:
            verify_archive(archive)
        state['archives_verified'] = True; save(state)
        if HOSTED:
            import subprocess
            if not state.get('workspace_archive'):
                state['workspace_archive'] = campaign.archive_worker(); save(state)
            if not state.get('controller_archive'):
                subprocess.run(['systemctl','stop','open-binder-design-archive.timer','open-binder-design-archive.service'],check=True)
                from infra.runtime.archive import archive
                state['controller_archive'] = archive(controller=True,verify=True); save(state)
            mode = ('evaluations' if state.get('evaluation_archives') else
                    'deferred' if state.get('outcome') == 'design_complete_evaluation_pending' else 'cleanup')
            request_finish(state, mode); save(state); return
        # Take one explicit final controller backup before stopping it.
        campaign.await_command(cpu, campaign.send(cpu, 'cd /opt/open-binder-design/project\n/opt/open-binder-design/venv/bin/python -m infra.runtime.archive --controller', 900))
        campaign.down()
        state['phase'] = 'finished'; state['finished_at'] = time.time(); save(state)


def evaluation_pause_requested(state):
    with campaign.infra.aws('s3').get_object(Bucket=state['lifecycle']['bucket'],
            Key=state['lifecycle']['prefix'] + '/evaluation-pause.json')['Body'] as body:
        return bool(json.loads(body.read())['requested'])


def start_evaluation_queue(state):
    guard = datetime.fromisoformat(campaign.state['deadline']).replace(tzinfo=timezone.utc).timestamp()
    cutoff = datetime.fromisoformat(plan['evaluation_stop_at']).timestamp() if plan.get('evaluation_stop_at') else guard
    state.setdefault('evaluation_stop_at', min(cutoff, guard - evaluation_reserve(plan)))
    state['phase'] = 'evaluation'
    save(state)  # Queue service reads the durable hosted state, never current operator config.
    campaign.await_command(campaign.base['ControllerInstanceId'], campaign.send(campaign.base['ControllerInstanceId'],
                           'systemctl enable --now open-binder-design-evaluation-queue', 60))
    state['evaluation_service_started'] = True
    save(state)


def stop_compute(state):
    if HOSTED and state.get('lifecycle'):
        from infra.aws.lifecycle import request_finish
        request_finish(state, 'retain')
        state['stop_pending'] = False; save(state); return
    if campaign.state.get('outputs'):
        instances = [campaign.state['outputs']['InstanceId'], campaign.base['ControllerInstanceId']]
        campaign.stop_instances(instances)
    state['stop_pending'] = False; save(state)


def handoff(state):
    if state.get('validation_only'):
        raise ValueError('Validation-only controls remain locally owned and cannot start a campaign')
    from infra.aws import lifecycle
    if not state.get('lifecycle'):
        lifecycle.install(state); save(state)
    owner=state['lifecycle']
    if owner.get('handoff')!='pending':
        return
    if owner.get('handoff_command'):
        # Observe the original request, including after a lost local connection.
        campaign.await_command(owner['controller'],owner['handoff_command'])
    elif owner.get('handoff_requested_at'):
        # A lost SendCommand response must never authorize another installation.
        result=lifecycle.cloud_status(state)['state']
        if result['lifecycle'].get('handoff')!='active':
            raise RuntimeError('Uncertain AWS handoff: inspect the original SSM request; no command was replayed')
    else:
        lifecycle.probe(state,save)
        owner['handoff_requested_at']=time.time(); save(state)
        cid=lifecycle.start(state); save(state)
        campaign.await_command(owner['controller'],cid)
    owner['handoff']='active'; save(state)
    print('AWS lifecycle owns this run; the laptop may disconnect. Final receipt: s3://'+owner['bucket']+'/'+owner['receipt_key'])


def require_acquisition_only(state):
    if not state or state.get('lifecycle') or state['phase'] not in ('waiting', 'acquired'):
        raise ValueError('--acquire-only requires a locally owned waiting or acquired run')


def advance_local(state, acquire_only=False):
    """The operator acquires/restores once; AWS owns every subsequent phase."""
    if acquire_only:
        require_acquisition_only(state)
        if state['phase'] == 'waiting':
            advance(state)
        print('Acquisition-only phase:', state['phase'], '; no handoff or scientific clock. '
              'Use advance without --acquire-only to continue; the infrastructure guard is unchanged.')
        return
    if state.get('validation_only'):
        advance(state)
        return
    if state['phase']=='waiting':
        advance(state)
    if state['phase'] in ('acquired','validating','validating-evaluation','ready','search','evaluation'):
        handoff(state)
    elif state['phase']!='waiting':
        advance(state)


def preflight():
    from infra.inputs.target import verify as verify_target
    from infra.inputs.literature import verify as verify_literature
    for target in {plan['target'], *(item['target'] for item in plan.get('evaluation_queue', []))}:
        verify_target(ROOT / 'targets' / target, target)
    verify_literature(ROOT / 'campaign-literature')
    policy = evaluation_policy(plan)
    print(json.dumps({'project': 'Open Binder Design', 'target': plan['target'],
        'deployment': deployment_id(plan) or '(legacy)',
        'deployment_directory': str(deployment_dir(plan, ROOT)),
        'stacks': {key: campaign.infra.stack_name(key, plan)
                   for key in ('base', 'controller', 'campaign', 'capacity-network')},
        'gpu_source': gpu_source(plan),
        'instance_type': plan['instance_type'],
        'num_designs': plan['num_designs'], 'design_budget_seconds': plan['design_budget_seconds'],
        'evaluation_budget_seconds': policy['evaluation_budget_seconds'],
        'evaluation_mode': 'evaluation_only' if plan.get('evaluation_queue') else plan.get('evaluation_mode', 'immediate'),
        'evaluation_requests': len(plan.get('evaluation_queue', [])),
        'source_sha256': fingerprint(plan), 'capacity_acquired': False}, indent=2))


def main():
    global plan, STATE, HOSTED
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('operation', choices=['preflight', 'configure', 'status', 'refresh', 'advance', 'down', 'handoff', 'recover-installation', 'recover-readiness', 'recover-evaluation-staging', 'recover-archives', 'recover-finalizer', 'archive-incomplete', 'defer-evaluation', 'reconcile-evaluations', 'import-evaluation'])
    parser.add_argument('--hosted',action='store_true',help=argparse.SUPPRESS)
    parser.add_argument('--snapshot', help='Verified snapshot for first-time configuration')
    parser.add_argument('--validation-only', action='store_true',
                        help='Configure a labelled infrastructure control that stops at readiness; no design clock or model calls')
    parser.add_argument('--acquire-only', action='store_true',
                        help='Acquire and restore capacity without handoff; the paid infrastructure lifetime still runs')
    parser.add_argument('--workspace-archive', help='Existing S3 workspace archive for scored-run recovery')
    parser.add_argument('--archive-command', help='Original timed-out workspace archive SSM command')
    parser.add_argument('--run-dir', type=Path, help='Original deployment record directory for archive-incomplete')
    parser.add_argument('--thread', help='Explicit frozen thread for archive-incomplete')
    parser.add_argument('--reason', help='Reason for cancelling design and skipping evaluation')
    parser.add_argument('--inspect', action='store_true', help='Read-only archive-incomplete identity/status inspection')
    parser.add_argument('--wait', action='store_true', help='Follow archive-incomplete through its verified cleanup receipt')
    parser.add_argument('--import-spec', type=Path, help='Explicit legacy evaluation evidence and named overrides')
    parser.add_argument('--output', type=Path, help='Write the imported immutable request reference here')
    parser.add_argument('--update-ledger', action='store_true', help='Reconcile the original campaign ledger rows')
    args = parser.parse_args()
    if args.validation_only and args.operation != 'configure':
        parser.error('--validation-only belongs to configure; its selection is frozen with the run')
    if args.acquire_only and (args.operation != 'advance' or args.hosted):
        parser.error('--acquire-only belongs to local advance')
    HOSTED = args.hosted
    if HOSTED and args.operation!='advance':
        parser.error('The internal hosted mode only advances its existing deployment')
    if args.operation == 'import-evaluation':
        if not args.import_spec or not args.output:
            parser.error('import-evaluation requires --import-spec and --output')
        from infra.aws.evaluations import import_legacy
        import_legacy(args.import_spec, args.output)
        return
    if args.operation == 'reconcile-evaluations':
        if not args.run_dir:
            parser.error('reconcile-evaluations requires the evaluation owner --run-dir')
        from infra.aws.evaluations import reconcile
        with (args.run_dir / 'shakeout.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            reconcile(args.run_dir, ledger=args.update_ledger)
        return
    if args.import_spec or args.output or args.update_ledger:
        parser.error('Import and ledger options belong to their evaluation operations')
    if args.operation == 'archive-incomplete':
        if not args.run_dir or not args.thread or not args.reason:
            parser.error('archive-incomplete requires --run-dir, --thread and --reason')
        from infra.aws.incomplete import execute
        while not execute(args.run_dir, args.thread, args.reason, inspect=args.inspect):
            if not args.wait:
                break
            time.sleep(30)
        return
    if args.run_dir or args.thread or args.reason or args.inspect or args.wait:
        parser.error('--run-dir, --thread, --reason, --inspect and --wait belong to archive-incomplete')
    plan = load_plan()
    STATE = deployment_dir(plan, ROOT) / 'shakeout.json'
    if args.operation == 'preflight':
        preflight()
        return
    STATE.parent.mkdir(parents=True, exist_ok=True)
    with (STATE.parent / 'shakeout.lock').open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print('Another invocation owns this run; no overlapping action taken')
            return
        if args.operation == 'status':
            state = json.loads(STATE.read_text())
            print(json.dumps({**state, 'fingerprint_matches': state['plan_sha256'] == fingerprint(plan)}, indent=2))
            return
        campaign.base, campaign.state = campaign.initialize(plan['region'], plan=plan)
        if campaign.base['Account'] != plan['account']:
            raise ValueError('Wrong AWS account')
        existing = json.loads(STATE.read_text()) if STATE.exists() else None
        if args.operation == 'defer-evaluation':
            if not existing or not existing.get('portable_evaluation') or not existing.get('lifecycle'):
                raise ValueError('Deferral requires a portable AWS-owned run')
            if existing['phase'] in ('finished', 'failed', 'finalizing'):
                raise ValueError('This run is terminal; reconcile/import its saved evaluation instead')
            owner = existing['lifecycle']
            campaign.infra.aws('s3').put_object(Bucket=owner['bucket'], Key=owner['prefix'] + '/evaluation-pause.json',
                Body=json.dumps({'requested': True, 'requested_at': time.time()}).encode())
            print('Evaluation deferral requested; design retains its full clock. Follow refresh through verified cleanup.')
            return
        if args.acquire_only:
            # Reject operator misuse before failure handling can stop an existing run.
            require_acquisition_only(existing)
        if args.operation == 'recover-installation':
            from infra.aws.recovery.installation import recover
            recover(existing, plan, save, handoff)
            return
        if args.operation == 'recover-finalizer':
            from infra.aws.recovery.finalizer import recover
            recover(existing, plan)
            return
        if args.operation == 'recover-archives':
            from infra.aws.recovery.archive import recover
            recover(existing, plan, args.workspace_archive, args.archive_command)
            return
        if args.operation in ('recover-readiness', 'recover-evaluation-staging'):
            from infra.aws.recovery.readiness import recover
            recover(existing, plan, save, handoff,
                    evaluation_staging=args.operation == 'recover-evaluation-staging')
            return
        if args.operation=='refresh':
            if not existing or not existing.get('lifecycle'):
                raise ValueError('This run has no AWS lifecycle owner')
            from infra.aws.lifecycle import cloud_status
            result=cloud_status(existing)
            (STATE.parent/'cloud-status.json').write_text(json.dumps(result,indent=2)+'\n')
            print(json.dumps(result,indent=2)); return
        if existing and existing.get('lifecycle') and not HOSTED:
            owner=existing['lifecycle']
            if args.operation == 'down':
                campaign.infra.aws('s3').put_object(Bucket=owner['bucket'],Key=owner['prefix']+'/cancel.json',Body=b'{"requested":true}')
                print('AWS owner was asked to stop and retain recovery disks; inspect its durable receipt')
                return
            if owner.get('handoff')!='pending':
                print('AWS owns this run; local advancement is disabled:',owner['status_key'])
                return
        if args.operation == 'down':
            if STATE.exists():
                state = json.loads(STATE.read_text())
                state['phase'] = 'failed'
                state['last_error'] = 'Operator requested archival and cleanup'
                state['stop_pending'] = True
                save(state)
            campaign.down()
            if STATE.exists():
                state['stop_pending'] = False
                save(state)
            return
        if args.operation == 'configure':
            if not args.snapshot:
                parser.error('--snapshot is required')
            preflight()
            configure(args.snapshot, validation_only=args.validation_only)
            return
        state = json.loads(STATE.read_text())
        require_project(state)
        if state['plan_sha256'] != fingerprint(plan) or state['plan'] != plan:
            if HOSTED and state.get('lifecycle'):
                state.update(phase='failed',last_error='Hosted source/configuration fingerprint mismatch',stop_pending=True)
                save(state); stop_compute(state); return
            raise ValueError('The frozen experiment changed; review and explicitly reconfigure before acquisition')
        try:
            if HOSTED:
                if not state.get('lifecycle') or state['phase']=='waiting':
                    raise ValueError('Hosted runner requires an existing acquired owner; no acquisition is permitted')
                save(state)  # Publish adoption/health even when the saved phase is unchanged.
                with campaign.infra.aws('s3').get_object(Bucket=state['lifecycle']['bucket'],Key=state['lifecycle']['prefix']+'/cancel.json')['Body'] as body:
                    cancel=json.loads(body.read())['requested']
                if cancel:
                    state['last_error']='Operator requested cancellation and disk retention'
                    stop_compute(state); return
                advance(state)
            elif args.operation=='handoff':
                handoff(state)
            else:
                advance_local(state, acquire_only=args.acquire_only)
        except Exception as exc:
            state['last_error'] = type(exc).__name__ + ': ' + str(exc)[-2000:]
            save(state)
            if not HOSTED and state.get('lifecycle',{}).get('handoff_requested_at'):
                print('Handoff is not confirmed. Resume the saved request with advance; do not replay installation or assume laptop independence.')
                raise
            if transient(exc):
                print('Temporary control-plane failure; retry this saved phase on the next tick')
                raise SystemExit(1) from exc
            state['phase'] = 'failed'; state['stop_pending'] = True; save(state)
            try:
                stop_compute(state)
            except Exception as stop_error:
                state['stop_error'] = type(stop_error).__name__ + ': ' + str(stop_error)[-1000:]
                save(state)
            raise


if __name__ == '__main__':
    main()
