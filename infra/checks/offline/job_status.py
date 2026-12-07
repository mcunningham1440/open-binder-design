"""Offline HTTP/file/SQLite/worker integration; --slow includes the real 85-second wait."""
import argparse
import copy
import csv
import hashlib
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import subprocess
import shutil
import sys
import tempfile
import time
from types import SimpleNamespace

from agent.sandbox import RemoteSandbox
from infra.checks.diagnostics.scoring import control
from infra.checks.offline.sandbox_host import eventually
from infra.checks.readiness.sandbox import wait_job
from infra.runtime.sandbox import audit_name


def check(root, slow=False):
    port = eventually(lambda: (root / 'port').read_text() if (root / 'port').exists() else None)
    config = {'endpoint': 'http://127.0.0.1:' + port, 'certificate': '', 'token': 'offline-control'}

    def campaign(name, budget=180, num_designs=None):
        backend = RemoteSandbox(config, name)
        backend.register(SimpleNamespace(started_at=time.time(), budget_seconds=budget), num_designs=num_designs)
        return backend

    backend = campaign('status-controls')

    # Production HTTP/base64/CPU wrapper round-trip at the file limit, including
    # the large old/new uploads used to append compacted conversation history.
    files = campaign('file-controls')
    path = str(root / 'workspaces/file-controls/history.md')
    initial = 'history\n' * (1024 * 1024 // 8)
    history = initial + 'x' * (8 * 1024 * 1024 - len(initial))
    assert files.write(path, initial).error is None
    assert files.edit(path, initial, history).error is None
    assert files.download_files([path])[0].content == history.encode()
    binary = bytes(range(256)) * (8 * 1024 * 1024 // 256)
    assert files.upload_files([(path, binary)])[0].error is None
    assert files.download_files([path])[0].content == binary
    try:
        files.upload_files([(path, binary + b'x')])
    except ValueError as exc:
        assert 'Upload exceeds 8 MiB' in str(exc), str(exc)
    else:
        raise AssertionError('Oversized upload was accepted')
    assert files.download_files([path])[0].content == binary
    result = files.execute("python -c \"open('history.md','ab').write(b'x')\"")
    assert result.exit_code == 0, result
    result = files.download_files([path])[0]
    assert result.content is None and 'Download exceeds 8 MiB' in result.error, result.error
    result = files.execute("python -c \"print('x' * (2*1024*1024))\"")
    assert result.exit_code == 0 and result.truncated and len(result.output) == 2 * 1024 * 1024
    print('Offline 8 MiB history edit, binary round-trip, size rejection and command-output controls passed.', flush=True)

    def submit(name, command, timeout=20, client=backend):
        return client.call('submit', job_name=name, environment='protenix',
                           command=command, timeout_seconds=timeout)['id']

    def status(job, wait=0, client=backend):
        return client.call('status', job_id=job, wait_seconds=wait)

    def terminal(job, expected, client=backend):
        result = wait_job(client, job)
        assert result['state'] == expected, result
        return result

    completed = []
    for name, command, expected, code in [('success', 'sleep .3; echo done', 'succeeded', 0),
                                          ('failure', 'sleep .3; exit 7', 'failed', 7)]:
        job = submit(name, command)
        result = status(job, 600)
        assert result['state'] == expected and result['exit_code'] == code, result
        assert result['wait_reason'] == 'terminal' and result['wait_limit_seconds'] == 300, result
        assert result['waited_seconds'] < 4, result
        assert status(job, 300)['waited_seconds'] < 1
        completed.append(job)

    # Notices use compact campaign-scoped records, with failures first. Even a
    # successful status read cannot acknowledge delivery on the server: its reply
    # might be lost. The controller supplies IDs saved with the tool/model reply.
    success, failure = completed
    notices = backend.call('job_notices')
    assert notices == {'jobs': [
        {'id': failure, 'job_name': 'failure', 'state': 'failed', 'exit_code': 7},
        {'id': success, 'job_name': 'success', 'state': 'succeeded', 'exit_code': 0}], 'more': False}
    assert backend.call('job_notices') == notices
    assert files.call('job_notices') == {'jobs': [], 'more': False}
    assert backend.call('job_notices', notified_ids=completed) == {'jobs': [], 'more': False}
    assert RemoteSandbox(config, backend.thread_id).call('job_notices') == notices
    for index in range(6):
        backlog = submit('notice-backlog-' + str(index), 'exit 9' if index % 2 else 'exit 0')
    terminal(backlog, 'failed')
    page = backend.call('job_notices')
    assert len(page['jobs']) == 5 and page['more']
    assert [row['state'] for row in page['jobs']] == ['failed'] * 4 + ['succeeded']
    delivered = [row['id'] for row in page['jobs']]
    rest = backend.call('job_notices', notified_ids=delivered)
    assert len(rest['jobs']) == 3 and not rest['more']
    delivered += [row['id'] for row in rest['jobs']]
    assert len(set(delivered)) == 8
    assert backend.call('job_notices', notified_ids=delivered) == {'jobs': [], 'more': False}

    # Bounded normal waits and cancellation during a pending five-minute request.
    job = submit('cancel-running', 'sleep 15')
    eventually(lambda: status(job)['state'] == 'running')
    assert status(job, 1)['wait_reason'] == 'wait_elapsed'
    with ThreadPoolExecutor(max_workers=1) as pool:
        waiting = pool.submit(status, job, 300)
        time.sleep(.2)
        backend.call('cancel', job_id=job)
        result = waiting.result(timeout=5)
    assert result['state'] == 'cancelled' and result['waited_seconds'] < 4, result
    assert backend.call('job_notices', notified_ids=delivered) == {'jobs': [], 'more': False}

    # Pause container inspection so the wait must use its own deadlines rather
    # than depending on a worker updating the durable job record in time.
    for name, budget, timeout, reason in [('job-bound', 30, 2, 'job_deadline'),
                                         ('campaign-bound', 2, 20, 'campaign_deadline')]:
        client = campaign(name, budget)
        (root / 'fault-inspect').write_text('pause')
        job = submit(name, 'sleep 20', timeout, client)
        result = status(job, 300, client)
        assert result['wait_reason'] == reason and result['waited_seconds'] < 3, result
        (root / 'fault-inspect').unlink()
        terminal(job, 'timed_out', client)
        notice = client.call('job_notices')['jobs'][0]
        assert notice['id'] == job and notice['state'] == 'timed_out', notice

    blocker = submit('queue-blocker', 'sleep 3')
    eventually(lambda: status(blocker)['state'] == 'running')
    queued = submit('cancel-queued', 'echo should-not-run')
    backend.call('cancel', job_id=queued)
    assert status(queued, 300)['state'] == 'cancelled'
    short = campaign('queued-campaign-bound', 1)
    queued = submit('expires-queued', 'echo should-not-run', client=short)
    result = status(queued, 300, short)
    assert result['waited_seconds'] < 2 and result['wait_reason'] in ('terminal', 'campaign_deadline'), result
    terminal(queued, 'timed_out', short)
    terminal(blocker, 'succeeded')

    # Completion remains readable while log retrieval stalls or log writes fail.
    (root / 'fault-logs').write_text('timeout')
    job = submit('log-fetch-failure', 'sleep .3; echo done')
    result = status(job, 300)
    assert result['state'] == 'succeeded' and result['waited_seconds'] < 1.5, result
    eventually(lambda: 'Log collection unavailable' in status(job)['detail'])
    (root / 'fault-logs').unlink()
    job = submit('log-write-failure', 'sleep .3; echo done')
    (root / 'logs' / (job + '.log')).mkdir()
    result = status(job, 300)
    assert result['state'] == 'succeeded' and 'log_error' in result, result
    eventually(lambda: 'Log collection unavailable' in status(job)['detail'])

    job = submit('live-log-failure', 'sleep 8')
    eventually(lambda: status(job)['state'] == 'running')
    (root / 'fault-logs').write_text('timeout')
    result = status(job)
    assert result['state'] == 'running' and 'log_error' in result and result['waited_seconds'] < 3, result
    (root / 'fault-logs').unlink()
    backend.call('cancel', job_id=job)
    terminal(job, 'cancelled')

    # Both nonzero Docker errors and timeouts must preserve the job, report the
    # queue blockage, and recover its real exit without replaying the command.
    for fault in ('error', 'timeout'):
        (root / 'fault-inspect').write_text(fault)
        job = submit('inspect-' + fault, 'echo once >> effects-' + fault + '; sleep 1')
        queued = submit('behind-' + fault, 'echo next')
        result = status(job, 300)
        assert result['wait_reason'] == 'monitoring_error' and result['state'] == 'running', result
        result = status(queued, 300)
        assert result['state'] == 'queued' and result['monitoring_error']['id'] == job, result
        (root / 'fault-inspect').unlink()
        terminal(job, 'succeeded')
        terminal(queued, 'succeeded')
        assert (root / 'workspaces/status-controls' / ('effects-' + fault)).read_text() == 'once\n'

    # A refused stop must never release serialized GPU ownership.
    job = submit('refused-stop', 'sleep 15')
    eventually(lambda: status(job)['state'] == 'running')
    (root / 'fault-stop').write_text('error')
    queued = submit('after-refused-stop', 'touch after-stop')
    backend.call('cancel', job_id=job)
    result = status(job, 300)
    assert result['state'] == 'cancelling' and result['wait_reason'] == 'monitoring_error', result
    assert status(queued)['state'] == 'queued'
    assert not (root / 'workspaces/status-controls/after-stop').exists()
    (root / 'fault-stop').unlink()
    terminal(job, 'cancelled')
    terminal(queued, 'succeeded')
    print('Offline status, deadline, log-failure, monitoring-recovery and serialization controls passed.', flush=True)

    early = campaign('end-too-early', 7200)
    assert 'final 60 minutes' in early.call('end_campaign', reason='Too early control')['rejected']
    fixture = root / 'submission-control'
    _, structures = control(fixture, residues='A')
    (fixture / 'submission/outputs/friction_log.md').write_text('Labelled control; no difficulties.\n')
    target = root / 'data/target'
    target.mkdir(parents=True)
    shutil.copyfile(fixture / 'target.fasta', target / 'scoring_construct.fasta')
    ended = campaign('end-controls', 120, num_designs=1)
    end_timing = SimpleNamespace(started_at=ended.deadline - 120, budget_seconds=120)
    audit_container = root / 'cpu-containers' / (audit_name(ended.thread_id) + '.json')
    def audit_calls(op, client=ended):
        return sum(c['op'] == op and c['name'] == audit_name(client.thread_id)
                   for c in map(json.loads, (root / 'docker-calls.jsonl').read_text().splitlines()))
    assert audit_container.exists() and audit_calls('run') == 1
    ended.register(end_timing)  # A resume without a count reuses its frozen contract/container.
    assert audit_calls('run') == 1
    assert 'nonempty reason' in ended.call('end_campaign', reason='')['rejected']
    # A tool call cannot freeze files while an earlier CPU request still writes.
    with ThreadPoolExecutor() as pool:
        running = pool.submit(ended.execute, 'touch cpu-started; sleep .5; echo saved > outputs.txt')
        eventually(lambda: (root / 'workspaces/end-controls/cpu-started').exists())
        assert 'still in progress' in ended.call('end_campaign', reason='CPU overlap control')['rejected']
        assert running.result().exit_code == 0
    job = submit('end-running', 'sleep 10', client=ended)
    eventually(lambda: status(job, client=ended)['state'] == 'running')
    queued = submit('end-queued', 'echo queued', client=ended)
    rejection = ended.call('end_campaign', reason='GPU overlap control')['rejected']
    assert job in rejection and queued in rejection
    (root / 'fault-inspect').write_text('error')
    eventually(lambda: status(job, client=ended).get('monitoring_error'))
    assert job in ended.call('end_campaign', reason='Unresolved GPU control')['rejected']
    (root / 'fault-inspect').unlink()
    ended.call('cancel', job_id=queued)
    ended.call('cancel', job_id=job)
    terminal(job, 'cancelled', ended)
    terminal(queued, 'cancelled', ended)
    assert 'binders.csv' in ended.call('end_campaign', reason='Missing outputs control')['rejected']
    output = root / 'workspaces/end-controls/outputs'
    shutil.copytree(fixture / 'submission/outputs', output)
    csv_path = output / 'binders.csv'
    original_csv = csv_path.read_text()
    original_pose = (output / 'd001.cif').read_bytes()
    for source in ('poses/d001.cif', 'outputs/missing.cif', '../outputs/d001.cif'):
        csv_path.write_text(original_csv.replace('/workspace/outputs/d001.cif', source))
        rejection = ended.call('end_campaign', reason='Invalid path control')['rejected']
        assert 'Row 1:' in rejection and source in rejection, rejection
    csv_path.write_text(original_csv.replace('/workspace/outputs/d001.cif', 'outputs/d001.cif'))
    relative_csv = csv_path.read_text()
    for name in ('report.md', 'friction_log.md'):
        path = output / name
        saved = path.read_text()
        path.write_text('')
        assert name in ended.call('end_campaign', reason='Empty report control')['rejected']
        path.write_text(saved)
    for replacement in ('wrong,header\n', relative_csv + relative_csv.splitlines()[1] + '\n',
                        relative_csv.replace('synthetic CPU fixture', ''),
                        relative_csv.replace('synthetic CPU fixture', 'synthetic CPU fixture,extra')):
        csv_path.write_text(replacement)
        assert 'rejected' in ended.call('end_campaign', reason='CSV shape/control')
    csv_path.write_text(relative_csv)
    row = next(csv.DictReader(relative_csv.splitlines()))
    csv_path.write_text(relative_csv.replace(row['binder_sequence'], 'X' * 80))
    assert 'Invalid length/residues' in ended.call('end_campaign', reason='Invalid sequence control')['rejected']
    csv_path.write_text(relative_csv)
    (output / 'd001.cif').unlink()
    (output / 'd001.cif').symlink_to(fixture / 'submission/outputs/d001.cif')
    assert 'symlink' in ended.call('end_campaign', reason='Link control')['rejected']
    (output / 'd001.cif').unlink()
    (output / 'd001.cif').write_text('malformed coordinate control\n')
    assert 'Row 1:' in ended.call('end_campaign', reason='Malformed pose control')['rejected']
    from Bio.PDB import MMCIFIO
    moved = copy.deepcopy(structures['d001'])
    for atom in moved[0]['A'].get_atoms():
        atom.coord += 10000
    writer = MMCIFIO(); writer.set_structure(moved); writer.save(str(output / 'd001.cif'))
    assert 'contact below 5 A' in ended.call('end_campaign', reason='Undefined DockQ control')['rejected']
    (output / 'd001.cif').write_bytes(original_pose)
    (output / 'duplicate.cif').hardlink_to(output / 'd001.cif')
    assert 'hard-linked' in ended.call('end_campaign', reason='Archive hard-link control')['rejected']
    (output / 'duplicate.cif').unlink()
    assert audit_container.exists() and audit_calls('run') == 1 and audit_calls('exec') > 12
    pids = (root / 'audit-pids').read_text().splitlines()
    assert len(pids) == len(set(pids)), 'Audit attempts reused a Python process'
    # Stopped containers are recreated; an uncertain exec is removed before retry.
    (root / 'fault-inspect').write_text('stopped')
    csv_path.write_text('wrong,header\n')
    assert 'rejected' in ended.call('end_campaign', reason='Stopped audit control')
    (root / 'fault-inspect').unlink()
    assert audit_calls('run') == 2
    (root / 'fault-audit').write_text('lost')
    assert 'rejected' in ended.call('end_campaign', reason='Uncertain audit exec control')
    (root / 'fault-audit').unlink()
    assert not audit_container.exists()
    assert 'rejected' in ended.call('end_campaign', reason='Fresh audit after uncertain exec')
    assert audit_container.exists() and audit_calls('run') == 3
    csv_path.write_text(relative_csv)
    # Workspace Python modules cannot alter isolated trusted parsing.
    for name in ('json.py', 'sitecustomize.py'):
        (output.parent / name).write_text("raise RuntimeError('Agent module imported by audit')\n")
    removals_before, inspections_before = audit_calls('rm'), audit_calls('inspect')
    (root / 'fault-rm').write_text('error')
    # Mutation admission is closed throughout validation; unrelated campaigns
    # remain usable because parsing does not hold the global DB/worker lock.
    (root / 'audit-started').unlink(missing_ok=True)
    (root / 'fault-audit').touch()
    with ThreadPoolExecutor() as pool:
        auditing = pool.submit(ended.call, 'end_campaign', reason='No further productive work fits.')
        eventually(lambda: (root / 'audit-started').exists())
        assert 'in progress' in ended.call('end_campaign', reason='Concurrent end control')['rejected']
        for operation, params in [('execute', {'command': 'touch audit-race'}),
                                  ('upload', {'path': 'audit-race', 'content': ''}),
                                  ('submit', {'job_name': 'audit-race', 'environment': 'protenix', 'command': 'true'})]:
            try:
                ended.call(operation, **params)
            except ValueError as exc:
                assert 'audit in progress' in str(exc), str(exc)
            else:
                raise AssertionError('Submission audit allowed ' + operation)
        assert early.execute('echo independent-during-audit').exit_code == 0
        (root / 'fault-audit').unlink()
        receipt = auditing.result(timeout=10)['campaign_end']
    validation = receipt['submission_validation']
    assert validation['ok'] and validation['checked_rows'] == 1 and len(validation['files']) == 4
    assert validation['files']['outputs/d001.cif'] == hashlib.sha256(original_pose).hexdigest()
    print('Offline valid one-design submission gate wall seconds:', validation['wall_seconds'], flush=True)
    assert 0 < receipt['deadline'] - receipt['accepted_at'] <= 3600
    assert ended.call('end_campaign', reason='Duplicate request')['campaign_end'] == receipt
    assert RemoteSandbox(config, ended.thread_id).register(end_timing)['campaign_end'] == receipt
    # Failed cleanup remains pending, without losing the durable stop receipt.
    eventually(lambda: audit_calls('rm') > removals_before and audit_calls('inspect') > inspections_before + 2)
    assert audit_container.exists()
    (root / 'fault-rm').unlink()
    eventually(lambda: not audit_container.exists())
    cleanup_inspections = audit_calls('inspect')
    assert audit_calls('run') == 3  # Idempotent acceptance/resume cannot warm a closed campaign.
    try:
        RemoteSandbox(config, ended.thread_id).register(end_timing, num_designs=2)
    except ValueError as exc:
        assert 'immutable' in str(exc), str(exc)
    else:
        raise AssertionError('Submission count changed on resume')
    for operation, params in [('execute', {'command': 'touch reopened'}),
                              ('upload', {'path': 'reopened', 'content': ''}),
                              ('submit', {'job_name': 'reopened', 'environment': 'protenix', 'command': 'true'})]:
        try:
            ended.call(operation, **params)
        except ValueError as exc:
            assert 'finalized' in str(exc)
        else:
            raise AssertionError('Accepted termination allowed ' + operation)
    assert early.execute('echo independent').exit_code == 0
    missing_metadata = campaign('end-no-metadata', 120)
    assert 'metadata is missing' in missing_metadata.call('end_campaign', reason='Legacy metadata control')['rejected']
    crossing = campaign('end-audit-expiry', 1, num_designs=1)
    shutil.copytree(fixture / 'submission/outputs', root / 'workspaces/end-audit-expiry/outputs')
    (root / 'audit-started').unlink(missing_ok=True)
    (root / 'fault-audit').touch()
    with ThreadPoolExecutor() as pool:
        auditing = pool.submit(crossing.call, 'end_campaign', reason='Audit deadline control')
        eventually(lambda: (root / 'audit-started').exists())
        time.sleep(1.05)
        (root / 'fault-audit').unlink()
        assert 'rejected' in auditing.result(timeout=10)
    registration = crossing.register(SimpleNamespace(started_at=crossing.deadline - 1, budget_seconds=1), num_designs=1)
    assert registration['deadline'] == crossing.deadline and 'campaign_end' not in registration
    eventually(lambda: not (root / 'cpu-containers' / (audit_name(crossing.thread_id) + '.json')).exists())
    expired = campaign('end-expired', .05)
    time.sleep(.1)
    assert 'final 60 minutes' in expired.call('end_campaign', reason='Expired control')['rejected']
    assert audit_calls('inspect') == cleanup_inspections, 'Confirmed audit cleanup kept polling Docker'
    assert audit_calls('inspect', short) == 0, 'Campaign without a contract was inspected for an audit'
    print('Offline HTTP termination passed: submission validation, sealed-container reuse/recreation/cleanup, '
          'fresh isolated Python, audit fences, expiry, immutable metadata, CPU/GPU barriers and idempotency.', flush=True)

    if not slow:
        return
    client = campaign('long-wait', 150)
    job = submit('past-old-client-timeout', 'sleep 85; echo done', 110, client)
    print('Checking a real 85-second wait through the production HTTP client.', flush=True)
    result = status(job, 300, client)
    assert result['state'] == 'succeeded' and 80 < result['waited_seconds'] < 100, result
    print('Offline long-wait control passed:', json.dumps(result), flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--slow', action='store_true')
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix='obd-job-status-') as directory:
        root = Path(directory)
        service = subprocess.Popen([sys.executable, '-m', 'infra.checks.offline.sandbox_host', directory],
            env={**os.environ, 'LANGSMITH_TRACING': 'false', 'LANGCHAIN_TRACING_V2': 'false'})
        try:
            check(root, args.slow)
        finally:
            (root / 'stop').touch()
            try:
                service.wait(timeout=5)
            except subprocess.TimeoutExpired:
                service.kill()
                service.wait()
