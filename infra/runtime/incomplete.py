"""Trusted early-archive stages, dispatched only by infra/run.py archive-incomplete.

Execute alongside a frozen deployment without replacing its scientific source.
Each stage writes a durable receipt; it never starts models, evaluation or hosts.
"""
import base64
from contextlib import nullcontext
import fcntl
import hashlib
import json
import inspect
from pathlib import Path
import subprocess
import sys
import time
from urllib.parse import urlparse

import boto3

PROJECT = Path('/opt/open-binder-design/project')


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix('.tmp')
    tmp.write_text(json.dumps(value, indent=2) + '\n')
    tmp.replace(path)


def verify(s3, bucket, receipt):
    location = urlparse(receipt['artifact'])
    if location.scheme != 's3' or location.netloc != bucket or not location.path.startswith('/jobs/'):
        raise ValueError('Archive outside the selected deployment')
    digest = hashlib.sha256()
    with s3.get_object(Bucket=bucket, Key=location.path.lstrip('/'))['Body'] as stream:
        for part in iter(lambda: stream.read(8 * 1024**2), b''):
            digest.update(part)
    if digest.hexdigest() != receipt['sha256']:
        raise ValueError('Archive readback mismatch')
    return {**receipt, 'verified': True}


def stop_units(units):
    existing = []
    for unit in units:
        loaded = subprocess.run(['systemctl', 'show', unit, '--property=LoadState', '--value'],
                                capture_output=True, text=True)
        # Evaluation has no service until design freezes. Absence is already stopped.
        if loaded.stdout.strip() == 'not-found':
            continue
        if loaded.returncode:
            raise subprocess.CalledProcessError(loaded.returncode, loaded.args,
                                                output=loaded.stdout, stderr=loaded.stderr)
        existing.append(unit)
    if existing:
        subprocess.run(['systemctl', 'disable', '--now', *existing], check=True)
    for unit in existing:
        result = subprocess.run(['systemctl', 'show', unit, '--property=ActiveState', '--value'],
                                capture_output=True, text=True, check=True)
        if result.stdout.strip() not in ('inactive', 'failed'):
            raise ValueError('Service did not stop: ' + unit)


def controller_state(settings):
    from infra.inputs.config import deployment_dir
    folder = deployment_dir(settings['plan'], PROJECT)
    path = folder / 'shakeout.json'
    state = json.loads(path.read_text())
    identity = ('id', 'owner', 'document', 'document_version', 'role', 'bucket', 'prefix',
                'status_key', 'receipt_key', 'guard', 'stack_id', 'controller', 'worker')
    if (state['plan'] != settings['plan'] or state['plan_sha256'] != settings['plan_sha256']
            or any(state['lifecycle'].get(k) != settings['owner'].get(k) for k in identity)):
        raise ValueError('Controller ownership changed')
    if (PROJECT / '.open-binder-design/evaluations' / settings['thread']).exists():
        raise ValueError('Evaluation already exists; preserve it through normal recovery')
    return folder, path, state


def stop_controller(settings, *, hosted=False):
    folder, path, state = controller_state(settings)
    if state['phase'] != 'search':
        raise ValueError('Early teardown requires an active design search')
    stop_units(([] if hosted else ['open-binder-design-lifecycle.service']) + [
                'open-binder-design-campaign@' + settings['thread'] + '.service',
                'open-binder-design-evaluation@' + settings['thread'] + '.service',
                'open-binder-design-archive.timer', 'open-binder-design-archive.service'])
    with (nullcontext() if hosted else (folder / 'shakeout.lock').open('a')) as lock:
        if not hosted:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        folder, path, state = controller_state(settings)  # Recheck after lifecycle stop.
        if state['phase'] != 'search':
            raise ValueError('Lifecycle advanced while stopping; preserve disks')
        timer = json.loads((PROJECT / '.open-binder-design/timers' / (settings['thread'] + '.json')).read_text())
        if timer['budget_seconds'] != settings['plan']['design_budget_seconds']:
            raise ValueError('Immutable design timer differs from the saved plan')
        write(folder / 'history' / ('incomplete-' + settings['owner']['id']) / 'before-stop.json', state)
        state.update(phase='archiving-incomplete', outcome='cancelled_early',
                     evaluation_result={'status': 'skipped', 'reason': 'operator_cancelled'},
                     incomplete=dict(thread=settings['thread'], reason=settings['reason'],
                         requested_at=settings['requested_at'], stopped_at=time.time(), timer=timer))
        write(path, state)
        supervisor = PROJECT / '.open-binder-design/supervisors' / settings['thread'] / 'status.json'
        status = json.loads(supervisor.read_text())
        status.update(status='cancelled', updated_at=time.time())
        status.setdefault('events', []).append(dict(kind='operator_cancelled', time=time.time(),
                                                   reason=settings['reason']))
        write(supervisor, status)
        return state


def archive_worker(settings):
    from infra.runtime import sandbox
    from infra.runtime.archive import archive
    config = json.loads(sandbox.CONFIG.read_text())
    if config['Bucket'] != settings['owner']['bucket'] or config['Region'] != settings['plan']['region']:
        raise ValueError('Worker belongs to another deployment')
    sandbox.SETTINGS = config
    registered = sandbox.campaign(settings['thread'], active=False)
    timer = settings['stopped']['incomplete']['timer']
    if (registered['started'] != timer['started_at'] or registered['budget'] != timer['budget_seconds']):
        raise ValueError('Worker and controller immutable clocks differ')
    stop_units(['open-binder-design-archive.timer', 'open-binder-design-archive.service', 'open-binder-design-sandbox.service'])
    running = sandbox.docker('ps', '--filter', 'label=open-binder-design.campaign', '--format', '{{.ID}}').stdout.split()
    for container in running:
        label = sandbox.docker('inspect', '--format', '{{index .Config.Labels "open-binder-design.campaign"}}', container).stdout.strip()
        if label != settings['thread']:
            raise ValueError('Another campaign is active on this worker; retain disks')
    evidence = sandbox.ROOT / 'control' / settings['thread'] / 'incomplete'
    evidence.mkdir(parents=True, exist_ok=True)
    with sandbox.database() as db:
        jobs = [dict(row) for row in db.execute('SELECT * FROM jobs WHERE thread=?', (settings['thread'],))]
    write(evidence / 'jobs-before-cancellation.json', jobs)
    containers = sandbox.docker('ps', '-a', '--filter', 'label=open-binder-design.campaign=' + settings['thread'],
                                '--format', '{{.Names}}').stdout.split()
    for container in containers:
        # Stop before collecting untruncated Docker logs, including masked exceptions.
        sandbox.docker('stop', '-t', '10', container)
        with (evidence / (container + '.log')).open('wb') as stream:
            subprocess.run(['docker', 'logs', container], stdout=stream, stderr=stream, check=True, timeout=120)
    if sandbox.docker('ps', '-q', '--filter', 'label=open-binder-design.campaign').stdout.strip():
        raise ValueError('Campaign containers are still running')
    # This helper also runs against a campaign's older frozen sandbox source.
    scope = {'archive_scope': 'submission'} if 'archive_scope' in inspect.signature(sandbox.finalize).parameters else {}
    design = sandbox.finalize(settings['thread'], **scope)
    with sandbox.database() as db:
        db.execute("UPDATE jobs SET state='cancelled',finished=?,exit_code=137,detail='Operator cancelled early' "
                   "WHERE thread=? AND state IN ('queued','running','cancelling')", (time.time(), settings['thread']))
    s3 = boto3.client('s3', region_name=settings['plan']['region'])
    design = verify(s3, settings['owner']['bucket'], design)
    workspace = archive(verify=True)
    subprocess.run(['sync'], check=True)
    return dict(design_archive=design, workspace_archive=workspace, quiesced=True,
                thread=settings['thread'], original_timer=timer)


def archive_controller(settings, *, hosted=False):
    from infra.runtime.archive import archive
    folder, path, state = controller_state(settings)
    with (nullcontext() if hosted else (folder / 'shakeout.lock').open('a')) as lock:
        if not hosted:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if state['phase'] != 'archiving-incomplete' or state['incomplete'] != settings['stopped']['incomplete']:
            raise ValueError('Controller cancellation receipt changed')
        timer = json.loads((PROJECT / '.open-binder-design/timers' / (settings['thread'] + '.json')).read_text())
        worker = settings['worker']
        if timer != worker['original_timer'] or not worker['quiesced'] or worker['thread'] != settings['thread']:
            raise ValueError('Worker finalization identity or clock changed')
        state.update(design_result={'status': 'cancelled', 'archive': worker['design_archive']},
                     workspace_archive=worker['workspace_archive'])
        state['incomplete']['quiesced'] = True
        write(path, state)
        supervisor = PROJECT / '.open-binder-design/supervisors' / settings['thread'] / 'status.json'
        status = json.loads(supervisor.read_text())
        status['archive'] = worker['design_archive']; write(supervisor, status)
        state['controller_archive'] = archive(controller=True, verify=True)
        return state


def main(settings, stage):
    from infra.inputs.config import load_plan
    if load_plan() != settings['plan'] or settings['thread'] != settings['plan']['thread']:
        raise ValueError('Frozen host plan does not match the selected campaign')
    config = json.loads((PROJECT / '.open-binder-design/aws.json').read_text())
    if config['Bucket'] != settings['owner']['bucket'] or config['Region'] != settings['plan']['region']:
        raise ValueError('Host archive destination differs from the frozen owner')
    if time.time() + 1200 >= settings['deadline']:
        raise ValueError('Original infrastructure deadline cannot fit archival')
    result = {'stop': stop_controller, 'worker': archive_worker, 'controller': archive_controller}[stage](settings)
    s3 = boto3.client('s3', region_name=settings['plan']['region'])
    key = settings['owner']['prefix'] + '/incomplete/' + stage + '.json'
    data = (json.dumps(result, indent=2) + '\n').encode()
    s3.put_object(Bucket=settings['owner']['bucket'], Key=key, Body=data, IfNoneMatch='*')
    with s3.get_object(Bucket=settings['owner']['bucket'], Key=key)['Body'] as body:
        if body.read() != data:
            raise ValueError('Stage receipt readback mismatch')
    if stage in ('stop', 'controller'):
        s3.put_object(Bucket=settings['owner']['bucket'], Key=settings['owner']['status_key'], Body=data)
    print(json.dumps({'stage': stage, 'receipt': key}), flush=True)


if __name__ == '__main__':
    main(json.loads(base64.b64decode(sys.argv[2])), sys.argv[1])
