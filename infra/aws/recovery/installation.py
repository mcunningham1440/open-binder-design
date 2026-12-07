"""Explicit retained-host recovery before AWS adoption or a scientific clock."""
from datetime import datetime, timezone
import hashlib
import json
import shlex
import time

from infra.aws import campaign
from infra.aws.bundle import fingerprint
from infra.inputs.config import gpu_source, admission_seconds


def recover(state, plan, save, handoff):
    if not state or state['plan'] != plan:
        raise ValueError('Installation recovery cannot change the frozen plan')
    owner = state.get('lifecycle')
    if owner and (state.get('installation_recovery') or owner.get('handoff') != 'pending'
            or any(owner.get(key) for key in ('host_probe_execution', 'handoff_requested_at', 'handoff_command'))):
        raise ValueError('An AWS-owned run must use its existing recovery workflow')
    source = gpu_source(plan)
    if source['type'] != 'capacity_block':
        raise ValueError('Installation recovery requires the existing purchased reservation')
    block = campaign.capacity_block(source, plan['instance_type'], plan['availability_zones'])
    if block['State'] != 'active' or campaign.capacity_terms(block) != state['capacity_block']:
        raise ValueError('The original reservation must remain active and unchanged')
    guard = datetime.fromisoformat(campaign.state['deadline']).replace(tzinfo=timezone.utc).timestamp()
    now = time.time()
    if now + admission_seconds(plan, now) > guard:
        raise ValueError('Original infrastructure guard cannot fit the frozen run admission requirement')
    worker = campaign.state['outputs']['InstanceId']
    cpu = campaign.base['ControllerInstanceId']
    ec2, ssm, s3 = [campaign.infra.aws(name) for name in ('ec2', 'ssm', 's3')]
    hosts = {i['InstanceId']: i for r in ec2.describe_instances(InstanceIds=[worker, cpu])['Reservations']
             for i in r['Instances']}
    stack = campaign.infra.stack(campaign.STACK)
    outputs = {o['OutputKey']: o['OutputValue'] for o in stack['Outputs']}
    target = hosts[worker].get('CapacityReservationSpecification', {}).get('CapacityReservationTarget', {})
    if (stack['StackStatus'] != 'CREATE_COMPLETE' or outputs != campaign.state['outputs']
            or hosts[worker].get('InstanceLifecycle') != 'capacity-block'
            or target.get('CapacityReservationId') != source['reservation_id']
            or hosts[worker]['InstanceType'] != plan['instance_type']
            or hosts[worker]['SubnetId'] != campaign.state['subnet_id']
            or hosts[worker]['Placement']['AvailabilityZone'] != block['AvailabilityZone']):
        raise ValueError('Retained worker/stack/reservation identity changed')
    for ident, expected in ((worker, campaign.STACK), (cpu, campaign.infra.CPU)):
        tags = {t['Key']: t['Value'] for t in hosts[ident].get('Tags', [])}
        if tags.get('aws:cloudformation:stack-name') != expected:
            raise ValueError('Retained host deployment tag changed')
    journal = state.get('installation_recovery')
    if journal is None:
        if (state['phase'] != 'failed' or state.get('stop_pending')
                or bool(campaign.state.get('installed')) != bool(owner)
                or not campaign.state.get('restore_verified')
                or any(h['State']['Name'] != 'stopped' for h in hosts.values())):
            raise ValueError('Recover only a stopped pre-handoff installation failure after verified restoration')
        stages = {}
        expected_stages = [('prepare_command', worker, 'Success'),
                           ('install_command', worker, 'Success' if owner else 'Failed')]
        if owner:
            if owner.get('controller') != cpu or owner.get('worker') != worker or owner.get('stack_id') != stack['StackId']:
                raise ValueError('Failed handoff identity changed')
            expected_stages += [('controller_install_command', cpu, 'Success')]
            probe = ssm.get_command_invocation(InstanceId=cpu, CommandId=owner['host_probe_command'])
            # This exact failure occurred before StartAutomationExecution. Never
            # discard an uncertain probe or one that may have started adoption.
            error = probe.get('StandardErrorContent', '')
            if (probe['Status'] != 'Failed' or probe.get('StandardOutputContent')
                    or 'AccessDeniedException' not in error or 'DescribeInstanceInformation' not in error):
                raise ValueError('Recover only a confirmed pre-adoption SSM access denial')
            stages['host_probe_command'] = probe
        for key, instance, expected in expected_stages:
            row = ssm.get_command_invocation(InstanceId=instance, CommandId=campaign.state[key])
            if row['Status'] != expected:
                raise ValueError('Saved restoration/installation outcome is not confirmed')
            stages[key] = row
        old = state['plan_sha256']
        history = campaign.STATE.parent / 'history' / ('installation-failed-' + old[:20])
        history.mkdir(parents=True, exist_ok=True)
        evidence = {'stages': stages, 'hosts': hosts, 'stack': stack,
                    'source_bundle': campaign.state['bundle'], 'original_fingerprint': old}
        for name in ('shakeout.json', 'campaign.json'):
            path = campaign.STATE.parent / name
            data = path.read_bytes()
            dest = history / name
            if dest.exists() and dest.read_bytes() != data:
                raise ValueError('Preserved installation failure record changed')
            dest.write_bytes(data)
            evidence[name] = json.loads(data)
        data = (json.dumps(evidence, indent=2, default=str) + '\n').encode()
        (history / 'evidence.json').write_bytes(data)
        digest = hashlib.sha256(data).hexdigest()
        key = 'jobs/campaign-recovery/' + plan['thread'] + '/installation-' + digest + '.json'
        s3.put_object(Bucket=campaign.base['Bucket'], Key=key, Body=data)
        with s3.get_object(Bucket=campaign.base['Bucket'], Key=key)['Body'] as body:
            if hashlib.sha256(body.read()).hexdigest() != digest:
                raise ValueError('Installation failure evidence readback mismatch')
        journal = dict(history=str(history), previous_fingerprint=old, started_at=time.time(),
                       evidence='s3://' + campaign.base['Bucket'] + '/' + key,
                       evidence_sha256=digest, stack_id=stack['StackId'], deadline=campaign.state['deadline'])
        if owner:
            journal['previous_lifecycle'] = owner
            journal['reinstall_required'] = True
            state.pop('lifecycle')
        state.update(phase='recovering-installation', plan_sha256=fingerprint(plan), installation_recovery=journal)
        save(state)
    if (state['plan_sha256'] != fingerprint(plan) or journal['stack_id'] != stack['StackId']
            or journal['deadline'] != campaign.state['deadline']):
        raise ValueError('Frozen installation recovery source/identity changed')

    def command(label, instance, script, timeout=300):
        if not journal.get(label):
            if journal.get(label + '_requested_at'):
                raise ValueError('Uncertain recovery command; inspect saved SSM evidence: ' + label)
            journal[label + '_requested_at'] = time.time(); save(state)
            journal[label] = campaign.send(instance, script, timeout); save(state)
        campaign.await_command(instance, journal[label])

    try:
        for ident in (worker, cpu):
            current = ec2.describe_instances(InstanceIds=[ident])['Reservations'][0]['Instances'][0]['State']['Name']
            if current == 'stopped':
                ec2.start_instances(InstanceIds=[ident])
            elif current not in ('pending', 'running'):
                raise ValueError('Retained host is not restartable: ' + current)
        ec2.get_waiter('instance_running').wait(InstanceIds=[worker, cpu], WaiterConfig={'Delay': 5, 'MaxAttempts': 120})
        campaign.verify_worker()
        thread = shlex.quote(plan['thread'])
        command('unstarted_command', cpu, f'''test ! -e /opt/open-binder-design/project/.open-binder-design/timers/{thread}.json
test ! -e /opt/open-binder-design/project/.open-binder-design/supervisors/{thread}
! systemctl is-active --quiet open-binder-design-lifecycle.service
''')
        script = 'export MODEL_VOLUME_ID=' + shlex.quote(campaign.state['outputs']['ModelVolumeId']) + '\n'
        script += (campaign.ROOT / 'infra/image/snapshot/mount.sh').read_text()
        script += f'''\ntest ! -e /opt/open-binder-design-models/campaigns/workspaces/{thread}
test ! -e /opt/open-binder-design-models/campaigns/control/{thread}
python3 - <<'UNSTARTED'
from pathlib import Path
import sqlite3
path = Path('/opt/open-binder-design-models/campaigns/state.sqlite')
if path.exists():
    with sqlite3.connect(path.as_uri() + '?mode=ro', uri=True) as db:
        if db.execute('SELECT 1 FROM campaigns WHERE thread=?', ({plan['thread']!r},)).fetchone():
            raise ValueError('Scientific sandbox already registered; preserve its original clock')
UNSTARTED
remaining=$(( {int(guard)} - $(date +%s) ))
test "$remaining" -gt 0
shutdown -h +$(( (remaining + 59) / 60 ))
nvidia-smi
'''
        command('mount_command', worker, script)
        state['portable_evaluation'] = not (state.get('validation_only') or plan.get('archive_only_at'))
        save(state)
        if not journal.get('installed'):
            if journal.get('installation_started') and not campaign.state.get('installed'):
                raise ValueError('Inspect saved installation commands before retrying uncertain installation')
            if journal.get('reinstall_required') and not journal.get('installation_started'):
                campaign.state['installed'] = False
                campaign.save(campaign.state)
            if not campaign.state.get('installed'):
                journal['installation_started'] = time.time(); save(state)
                campaign.install()
            journal['installed'] = True; save(state)
        state['phase'] = 'acquired'; state.pop('last_error', None); save(state)
        handoff(state)
    except Exception:
        campaign.stop_instances([worker, cpu])
        raise
