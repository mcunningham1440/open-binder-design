"""Offline launch recovery: real HTTP/SQLite/worker, intercepted Docker and CPU shells.

Includes a service-process restart after creation, lost responses, cancellation,
legacy-state migration and real wrapper fencing. No cloud, Docker daemon or GPU.
"""
import json
import os
from pathlib import Path
import sqlite3
import shutil
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace

from agent.sandbox import RemoteSandbox
from infra.checks.offline.sandbox_host import eventually
from infra.checks.readiness.sandbox import wait_job
from infra.checks.diagnostics.scoring import control
from infra.runtime.sandbox import GPU_WRAPPER, audit_name


def check(root):
    # An old running receipt has no safe evidence permitting a fresh launch.
    started = time.time()
    with sqlite3.connect(root / 'state.sqlite') as db:
        db.executescript('''
            CREATE TABLE campaigns(thread TEXT PRIMARY KEY,started REAL,budget REAL,deadline REAL);
            CREATE TABLE jobs(id TEXT PRIMARY KEY,thread TEXT,environment TEXT,command TEXT,
                timeout INTEGER,state TEXT,created REAL,started REAL,finished REAL,exit_code INTEGER,
                detail TEXT DEFAULT '',trace TEXT);
        ''')
        db.execute('INSERT INTO campaigns VALUES(?,?,?,?)', ('legacy', started, 600, started + 600))
        db.execute('INSERT INTO jobs(id,thread,environment,command,timeout,state,created,started,trace) VALUES(?,?,?,?,?,?,?,?,?)',
                   ('a' * 32, 'legacy', 'protenix', 'echo must-not-replay', 600, 'running', started, started, '{}'))

    def serve():
        (root / 'port').unlink(missing_ok=True)
        process = subprocess.Popen([sys.executable, '-m', 'infra.checks.offline.sandbox_host', str(root)],
            env={**os.environ, 'LANGSMITH_TRACING': 'false', 'LANGCHAIN_TRACING_V2': 'false'})
        port = eventually(lambda: (root / 'port').read_text() if (root / 'port').exists() else None)
        return process, {'endpoint': 'http://127.0.0.1:' + port, 'certificate': '', 'token': 'offline-control'}

    service, config = serve()
    try:
        legacy = RemoteSandbox(config, 'legacy')
        result = wait_job(legacy, 'a' * 32)
        assert result['state'] == 'interrupted' and result['started'] == started, result
        assert result['launch_phase'] is None and result['launch_attempts'] == 0
        # Preserve the fake daemon's audit container over a real service crash.
        fixture = root / 'submission-control'
        control(fixture, residues='A')
        target = root / 'data/target'; target.mkdir(parents=True)
        shutil.copyfile(fixture / 'target.fasta', target / 'scoring_construct.fasta')
        audit_client = RemoteSandbox(config, 'audit-restart')
        audit_timing = SimpleNamespace(started_at=time.time(), budget_seconds=600)
        audit_client.register(audit_timing, num_designs=1)
        audit_container = root / 'cpu-containers' / (audit_name(audit_client.thread_id) + '.json')
        assert audit_container.exists()

        def campaign(name, budget=90):
            client = RemoteSandbox(config, name)
            timing = SimpleNamespace(started_at=time.time(), budget_seconds=budget)
            client.register(timing)
            return client, timing

        def submit(client, name='one', command='echo once >> effects', timeout=60):
            return client.call('submit', job_name=name, environment='protenix',
                               command=command, timeout_seconds=timeout)['id']

        def issue(client, job):
            return eventually(lambda: (r if r.get('monitoring_error') else None)
                if (r := client.call('status', job_id=job)) else None)

        def starts(job):
            return sum(x['op'] == 'start' and x['name'] == 'obd-job-' + job
                for x in map(json.loads, (root / 'docker-calls.jsonl').read_text().splitlines()))

        for mode in ('timeout', 'after', 'delayed'):
            client, timing = campaign('create-' + mode)
            fault = root / 'fault-create'; fault.write_text(mode)
            job = submit(client)
            blocked = issue(client, job)
            queued = submit(client, 'next', 'echo next')
            assert client.call('status', job_id=queued)['state'] == 'queued'
            fault.unlink()
            if mode == 'after':
                # Restart the real service, retaining the SQLite receipt and fake
                # daemon's already-created container. The clock and job are adopted.
                service.kill(); service.wait()
                service, config = serve()
                audit_client = RemoteSandbox(config, audit_client.thread_id)
                audit_client.register(audit_timing)
                calls = list(map(json.loads, (root / 'docker-calls.jsonl').read_text().splitlines()))
                assert sum(c['op'] == 'run' and c['name'] == audit_name(audit_client.thread_id) for c in calls) == 2
                assert audit_container.exists()  # Recreated, never adopted with a possibly orphaned exec.
                assert 'binders.csv' in audit_client.call('end_campaign', reason='Restart audit control')['rejected']
                client = RemoteSandbox(config, client.thread_id)
                client.register(timing)
            result = wait_job(client, job)
            assert result['state'] == 'succeeded' and result['started'] == blocked['started'], result
            assert wait_job(client, queued)['state'] == 'succeeded'
            assert starts(job) == 1
            assert (root / 'workspaces' / client.thread_id / 'effects').read_text() == 'once\n'
            assert client.call('submit', job_name='one', environment='protenix',
                command='echo once >> effects', timeout_seconds=60)['id'] == job
            if mode == 'timeout':
                assert result['launch_attempts'] >= 2

        for mode in ('after', 'delayed'):
            client, _ = campaign('start-' + mode)
            fault = root / 'fault-start'; fault.write_text(mode)
            job = submit(client)
            issue(client, job)
            fault.unlink()
            assert wait_job(client, job)['state'] == 'succeeded'
            assert starts(job) == 1
            assert (root / 'workspaces' / client.thread_id / 'effects').read_text() == 'once\n'

        # A blocked create must not monopolize the HTTP/SQLite lock. Cancellation
        # fences execution even if creation completes after the cancel response.
        client, _ = campaign('cancel-create')
        fault = root / 'fault-create'; fault.write_text('pause')
        job = submit(client)
        eventually(lambda: client.call('status', job_id=job)['state'] == 'running')
        before = time.monotonic()
        client.call('cancel', job_id=job)
        assert time.monotonic() - before < 3
        fault.unlink()
        assert wait_job(client, job)['state'] == 'cancelled'
        assert starts(job) == 0 and not (root / 'workspaces/cancel-create/effects').exists()

        # Start may still be pending remotely. Never send it twice, including after
        # cancellation or expiry; the read-only cancellation marker fences late work.
        for mode, budget, cancel in [('delayed', 30, True), ('never', 3, False)]:
            client, _ = campaign('fence-' + mode, budget)
            fault = root / 'fault-start'; fault.write_text(mode)
            job = submit(client)
            issue(client, job)
            if cancel:
                client.call('cancel', job_id=job)
            fault.unlink()
            result = wait_job(client, job)
            assert result['state'] == ('cancelled' if cancel else 'timed_out'), result
            assert starts(job) == 1
            assert (root / 'control' / client.thread_id / ('cancelled-' + job)).exists()
            assert not (root / 'workspaces' / client.thread_id / 'effects').exists()

        print('Offline launch recovery passed: create retry, delayed creation, real service restart/audit recreation, '
              'lost/delayed start response, serialization, cancellation, deadlines and conservative legacy adoption.')
    finally:
        (root / 'stop').touch()
        try:
            service.wait(timeout=5)
        except subprocess.TimeoutExpired:
            service.kill(); service.wait()


def wrapper(root):
    marker, effect = root / 'cancelled', root / 'must-not-run'
    marker.touch()
    result = subprocess.run([sys.executable, '-c', GPU_WRAPPER, 'touch ' + str(effect),
                             str(time.time() + 10), str(marker)])
    assert result.returncode == 137 and not effect.exists()
    marker.unlink()
    ready = root / 'wrapper-ready'
    process = subprocess.Popen([sys.executable, '-c', GPU_WRAPPER,
        f'touch {ready}; sleep 2; touch {effect}', str(time.time() + 10), str(marker)])
    try:
        eventually(ready.exists)
        marker.touch()
        assert process.wait(timeout=3) == 137 and not effect.exists()
    finally:
        if process.poll() is None:
            marker.touch(); process.wait(timeout=3)
    print('Real CPU wrapper cancellation passed before and during execution.')
    marker.unlink()

    # Exercise the production GPU wrapper with CPU controls, not model inference.
    def run(command):
        return subprocess.run([sys.executable, '-c', GPU_WRAPPER, command,
            str(time.time() + 5), str(marker)], cwd=root, capture_output=True,
            text=True, timeout=10)

    result = run("printf 'ok\\n' | grep ok | tail -n 1")
    assert result.returncode == 0 and result.stdout == 'ok\n', result
    result = run("printf 'preserved\\n' > completed; for chunk in 1 2; do "
        "bash -c 'echo predictor-error; exit 7' | tail -n 1; "
        "echo unexpected >> continued; done; touch after-batch")
    assert result.returncode == 7 and result.stdout == 'predictor-error\n', result
    assert not (root / 'continued').exists() and not (root / 'after-batch').exists()
    assert (root / 'completed').read_text() == 'preserved\n'

    # An explicit handler can continue after a failed pipeline.
    result = run("for chunk in 1 2; do "
        "if bash -c 'exit 7' | tail -n 1; then exit 99; "
        "else echo handled; fi; done")
    assert result.returncode == 0 and result.stdout == 'handled\nhandled\n', result

    # A separate invocation repairs missing work without repeating completed work.
    result = run('for item in completed missing; do '
        'if [ -f "$item" ]; then continue; fi; '
        'printf "repaired\\n" > "$item"; echo "$item"; done')
    assert result.returncode == 0 and result.stdout == 'missing\n', result
    assert (root / 'completed').read_text() == 'preserved\n'
    assert (root / 'missing').read_text() == 'repaired\n'
    print('Real CPU wrapper pipeline failure, explicit handling and partial-work recovery passed.')


if __name__ == '__main__':
    with tempfile.TemporaryDirectory(prefix='obd-job-launch-') as directory:
        root = Path(directory)
        check(root)
        wrapper(root)
