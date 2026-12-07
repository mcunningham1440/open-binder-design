"""Retained-host recovery before a run or between completed evaluation attempts."""
from datetime import datetime, timezone
import json
import math
import shlex
import time

from infra.aws import campaign, lifecycle
from infra.aws.bundle import fingerprint
from infra.inputs.config import gpu_source, admission_seconds


def recover(state, plan, save, handoff, *, evaluation_staging=False):
    if not state or state['plan'] != plan:
        raise ValueError('Readiness recovery cannot change the experiment plan')
    source = gpu_source(plan)
    if not evaluation_staging and source['type'] != 'capacity_block':
        raise ValueError('Readiness recovery requires the existing purchased reservation')
    block = None
    if source['type'] == 'capacity_block':
        block = campaign.capacity_block(source, plan['instance_type'], plan['availability_zones'])
        if block['State'] != 'active' or campaign.capacity_terms(block) != state['capacity_block']:
            raise ValueError('The original reservation must remain active and unchanged')
    guard = datetime.fromisoformat(campaign.state['deadline']).replace(tzinfo=timezone.utc).timestamp()
    now = time.time()
    if now + admission_seconds(plan, now) > guard:
        raise ValueError('Original infrastructure guard cannot fit the frozen run admission requirement')
    ec2 = campaign.infra.aws('ec2')
    ids = [campaign.state['outputs']['InstanceId'], campaign.base['ControllerInstanceId']]
    hosts = ec2.describe_instances(InstanceIds=ids)
    worker = next(i for r in hosts['Reservations'] for i in r['Instances'] if i['InstanceId'] == ids[0])
    target = worker.get('CapacityReservationSpecification', {}).get('CapacityReservationTarget', {})
    if ((block and (worker.get('InstanceLifecycle') != 'capacity-block'
                   or target.get('CapacityReservationId') != source['reservation_id']
                   or worker['Placement']['AvailabilityZone'] != block['AvailabilityZone']))
            or (not block and worker.get('InstanceLifecycle') is not None)
            or worker['InstanceType'] != plan['instance_type']
            or worker['SubnetId'] != campaign.state['subnet_id']
            or worker['Placement']['AvailabilityZone'] not in plan['availability_zones']):
        raise ValueError('Retained worker placement or capacity identity changed')
    journal = state.get('readiness_recovery')
    recovering = 'recovering-evaluation-staging' if evaluation_staging else 'recovering-readiness'
    if state['phase'] in ('recovering-readiness', 'recovering-evaluation-staging') and state['phase'] != recovering:
        raise ValueError('Resume the saved recovery operation')
    receipt = state if state['phase'] == recovering else lifecycle.cloud_status(state)['state']
    if evaluation_staging:
        from infra.runtime.evaluation import request as requests
        from infra.inputs.config import ROOT
        stop = receipt.get('evaluation_stop_at')
        failure = (journal or {}).get('staging_failure') if state['phase'] == recovering else receipt.get('evaluation_staging_failure')
        owner = (journal or {}).get('previous') if state['phase'] == recovering else receipt['lifecycle']
        entries = receipt.get('evaluation_entries')
        if (not plan.get('evaluation_queue') or not entries or not receipt.get('evaluation_inputs_archive')
                or not failure or failure.get('lifecycle_id') != owner['id']
                or failure.get('request_id') not in {e['request']['id'] for e in entries}
                or not failure.get('command_id')):
            raise ValueError('Recovery requires a matching evaluation staging failure receipt')
        if type(stop) not in (int, float) or not math.isfinite(stop) or not now + 600 < stop <= guard:
            raise ValueError('Original evaluation deadline cannot fit another attempt')
        science = requests.science(ROOT)
        s3 = campaign.infra.aws('s3')
        if requests.encoded(entries) != requests.read(s3, receipt['evaluation_inputs_archive']):
            raise ValueError('Retained evaluation entries differ from the frozen queue archive')
        for entry in entries:
            request = requests.validate(entry['request'])
            bucket, _ = requests.location(entry['request_ref'])
            if request['science'] != science:
                raise ValueError('Staging recovery must preserve every original scientific source/pin')
            claim, _ = requests.ownership(s3, bucket, request)
            if not claim or claim != entry['claim']:
                raise ValueError('Frozen evaluation request ownership changed')
    if state['phase'] != recovering:
        owner = receipt['lifecycle']
        if (receipt['phase'] != 'failed' or receipt.get('finish_mode') != 'retain'
                or not receipt.get('recovery_disks_retained') or not receipt.get('controller_stopped')
                or receipt['plan'] != plan or owner['id'] != state['lifecycle']['id']
                or receipt.get('design_result') or receipt.get('native_evaluation_command')
                or (not evaluation_staging and (receipt.get('evaluation_stop_at') or receipt.get('evaluation_service_started')))
                or (evaluation_staging and not receipt.get('evaluation_service_started'))
                or not (receipt.get('validation_command') or receipt.get('readiness_scope'))):
            raise ValueError('Require a retained evaluation staging failure' if evaluation_staging
                             else 'Only a retained failure before native evaluation can recover here')
        execution = campaign.infra.aws('ssm').get_automation_execution(
            AutomationExecutionId=receipt['finalizer_execution'])['AutomationExecution']
        if execution['AutomationExecutionStatus'] != 'Success':
            raise ValueError('The previous finalizer must have finished before recovery')
        if any(i['State']['Name'] != 'stopped' for r in hosts['Reservations'] for i in r['Instances']):
            raise ValueError('Both retained instances must be stopped before recovery')
        if (campaign.infra.stack(campaign.STACK)['StackId'] != owner['stack_id']
                or ids != [owner['worker'], owner['controller']]):
            raise ValueError('The retained stack changed')
        history = campaign.STATE.parent / 'history' / (('staging-failed-' if evaluation_staging else 'readiness-failed-') + owner['id'])
        history.mkdir(parents=True, exist_ok=True)
        for name in ('shakeout.json', 'campaign.json', 'cloud-status.json'):
            original = campaign.STATE.parent / name
            if original.exists():
                target = history / name
                if target.exists() and target.read_bytes() != original.read_bytes():
                    raise ValueError('Preserved recovery evidence changed: ' + name)
                target.write_bytes(original.read_bytes())
        (history / 'receipt.json').write_text(json.dumps(receipt, indent=2) + '\n')
        journal = dict(previous=owner, previous_fingerprint=receipt['plan_sha256'],
                       started_at=time.time(), history=str(history), evaluation_staging=evaluation_staging)
        if evaluation_staging:
            journal['staging_failure'] = failure
        state = {k: receipt[k] for k in ('plan', 'snapshot', 'subnets', 'attempts',
                 'configured_at', 'acquiring_subnet')}
        for key in ('capacity_block', 'tracing_project', 'evaluation_entries', 'evaluation_inputs_archive', 'evaluation_stop_at'):
            if key in receipt:
                state[key] = receipt[key]
        # Freeze repaired source explicitly. Staging recovery additionally keeps
        # scientific hashes and completed attempt records unchanged.
        state['portable_evaluation'] = not bool(plan.get('archive_only_at'))
        if receipt.get('readiness_scope'):
            state['readiness_scope'] = receipt['readiness_scope']
        state.update(phase=recovering, plan_sha256=fingerprint(plan), readiness_recovery=journal)
        save(state)
    if state['plan_sha256'] != fingerprint(plan):
        raise ValueError('Recovery source changed after freezing')
    if not state.get('lifecycle'):
        state['lifecycle'] = lifecycle.provision(state)
        state['lifecycle']['handoff'] = 'pending'
        save(state)  # New receipt namespace and the original CPU stop deadline.

    def command(label, instance, script, timeout=900):
        if label not in journal:
            if journal.get(label + '_requested'):
                raise ValueError('Uncertain recovery command; inspect SSM before replay: ' + label)
            journal[label + '_requested'] = time.time(); save(state)
            journal[label] = campaign.send(instance, script, timeout); save(state)
        campaign.await_command(instance, journal[label])
        result = campaign.infra.aws('ssm').get_command_invocation(InstanceId=instance, CommandId=journal[label])
        return result['StandardOutputContent']

    try:
        for instance in ids:
            current = ec2.describe_instances(InstanceIds=[instance])['Reservations'][0]['Instances'][0]['State']['Name']
            if current == 'stopped':
                ec2.start_instances(InstanceIds=[instance])
            elif current not in ('pending', 'running'):
                raise ValueError('Retained host is not restartable: ' + current)
        ec2.get_waiter('instance_running').wait(InstanceIds=ids, WaiterConfig={'Delay':5,'MaxAttempts':120})
        campaign.verify_worker()  # Running membership must match the stopped target.
        thread = shlex.quote(plan['thread'])
        output = command('controller_archive_command', ids[1], f'''systemctl stop open-binder-design-lifecycle open-binder-design-archive.timer open-binder-design-archive.service
systemctl stop 'open-binder-design-campaign@*' 'open-binder-design-evaluation@*'
if systemctl cat open-binder-design-evaluation-queue.service >/dev/null 2>&1; then systemctl stop open-binder-design-evaluation-queue.service; fi
cd /opt/open-binder-design/project
test ! -e .open-binder-design/timers/{thread}.json
test ! -e .open-binder-design/supervisors/{thread}
/opt/open-binder-design/venv/bin/python -m infra.runtime.archive --controller --verify
''')
        journal['controller_archive'] = json.loads(output.strip().splitlines()[-1]); save(state)
        lifecycle.verify_archive(journal['controller_archive'])
        output = command('worker_archive_command', ids[0], '''systemctl stop open-binder-design-archive.timer open-binder-design-archive.service open-binder-design-sandbox
timeout 60 bash -o pipefail -c 'docker ps -q --filter label=open-binder-design.campaign | xargs -r docker stop -t 1'
cd /opt/open-binder-design/project
/opt/open-binder-design/service-venv/bin/python -m infra.runtime.archive --verify
''')
        journal['workspace_archive'] = json.loads(output.strip().splitlines()[-1]); save(state)
        lifecycle.verify_archive(journal['workspace_archive'])
        if evaluation_staging:
            marker = shlex.quote(json.dumps(journal['staging_failure'], separators=(',', ':')))
            output = command('staging_state_command', ids[1], f'''cd /opt/open-binder-design/project
/opt/open-binder-design/venv/bin/python - {marker} <<'RECOVERY'
import json
from pathlib import Path
import sys
from infra.inputs.config import load_plan, deployment_dir
from infra.runtime.evaluation.worker import staging_recovery_state
run = json.loads((deployment_dir(load_plan(), Path('.')) / 'shakeout.json').read_text())
print(json.dumps(staging_recovery_state(Path('.open-binder-design'), run, json.loads(sys.argv[1]))))
RECOVERY
''')
            journal['evaluation_state'] = json.loads(output.strip().splitlines()[-1]); save(state)
        if not journal.get('installed'):
            if journal.get('installation_started'):
                raise ValueError('Inspect the saved installation commands before retrying recovery')
            journal['installation_started'] = time.time(); save(state)
            campaign.install()
            journal['installed'] = True; save(state)
        if evaluation_staging and time.time() + 600 >= state['evaluation_stop_at']:
            raise ValueError('Original evaluation deadline cannot fit another attempt')
        # Rerun service gates; model receipts are reused only for the same acquisition and inputs.
        state['phase'] = 'acquired'; save(state)
        handoff(state)
    except Exception:
        campaign.stop_instances(ids)
        raise
