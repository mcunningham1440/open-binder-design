"""Live deployed sandbox gates; controller-deadline intercepts native model I/O.

Run on the CPU controller from the project directory. 'protocol' checks filesystem,
execution, jobs, and deadlines. 'recovery-start'/'recovery-finish' bracket an operator
restart of the GPU supervisor, exercising adoption rather than duplicate execution.
"""
import argparse
from dataclasses import asdict
import json
import shlex
import time
import subprocess
import sys
from uuid import uuid4

from agent.controller import ThreadTiming, STATE_DIR
from agent.sandbox import configured_sandbox

EVIDENCE = STATE_DIR / 'campaign-checks.json'


def expect_failure(call, text):
    try:
        call()
    except ValueError as exc:
        assert text.lower() in str(exc).lower(), str(exc)
        return str(exc)
    raise AssertionError('Expected rejection: ' + text)


def wait_job(backend, job_id):
    until = time.monotonic() + 180
    while time.monotonic() < until:
        result = backend.call('status', job_id=job_id, wait_seconds=30)
        if result['state'] in ('succeeded','failed','cancelled','timed_out','interrupted'):
            return result
        # Deadline-aware status can return before the worker persists the exit.
        # Bound elapsed time, not the number of these immediate responses.
        time.sleep(.25)
    raise TimeoutError(f'{job_id}: {result}')


def protocol():
    thread = 'protocol-' + uuid4().hex[:10]
    backend = configured_sandbox(STATE_DIR, thread)
    timing = ThreadTiming(budget_seconds=600)
    backend.register(timing)
    assert backend.write('/workspace/check.txt', 'alpha\n').error is None
    read = asdict(backend.read('/workspace/check.txt'))
    assert 'alpha' in json.dumps(read)
    assert backend.edit('/workspace/check.txt', 'alpha', 'beta').error is None
    assert backend.execute('cat /workspace/check.txt').output == 'beta\n'
    assert 'check.txt' in str(backend.ls('/workspace'))
    assert 'check.txt' in str(backend.glob('*.txt', '/workspace'))
    assert 'check.txt' in str(backend.grep('beta', '/workspace'))
    data = b'abc123\x00\xff' * 25000
    assert backend.upload_files([('/workspace/binary.dat', data)])[0].error is None
    assert backend.download_files(['/workspace/binary.dat'])[0].content == data
    large = 'x' * 70000
    assert backend.write('/workspace/large.txt', large).error is None
    assert backend.edit('/workspace/large.txt', large, 'large edit passed').error is None
    assert backend.execute('cat /workspace/large.txt').output == 'large edit passed'
    assert backend.delete('/workspace/check.txt').error is None
    assert backend.execute('test ! -e /workspace/check.txt').exit_code == 0
    assert backend.execute('echo expected-failure; exit 7').exit_code == 7
    timeout = backend.execute('sleep 15; touch /workspace/should-not-exist', timeout=1)
    assert timeout.exit_code == 124, timeout
    assert backend.execute('test ! -e /workspace/should-not-exist').exit_code == 0
    # Capture import or interpreter-shutdown hangs without relaxing isolation or
    # the execution deadline. Tracebacks remain in failed readiness evidence.
    isolation_code = '''import faulthandler,os,time
faulthandler.dump_traceback_later(30,repeat=True)
print('isolation import started',time.time(),flush=True)
import torch
assert not torch.cuda.is_available()
assert not any(k in os.environ for k in ['AWS_ACCESS_KEY_ID','AWS_SECRET_ACCESS_KEY','LANGSMITH_API_KEY'])
print('isolated',time.time(),flush=True)
'''
    isolation = backend.execute('test ! -S /var/run/docker.sock && test ! -e /opt/open-binder-design/sandbox.json && python -c ' + shlex.quote(isolation_code))
    assert isolation.exit_code == 0, isolation
    scorer = backend.execute('python -m evaluation.ipsae --help')
    assert scorer.exit_code == 0, scorer
    args = dict(job_name='idempotent', environment='esmfold2', command='echo once >> /workspace/once.txt; sleep 2', timeout_seconds=30)
    job = backend.call('submit', **args)
    duplicate = backend.call('submit', **args)
    assert job['id'] == duplicate['id']
    completed=backend.call('status', job_id=job['id'], wait_seconds=300)
    assert completed['state'] == 'succeeded',completed
    assert completed['wait_reason'] == 'terminal' and completed['waited_seconds'] < 30,completed
    assert backend.execute('wc -l < /workspace/once.txt').output.strip() == '1'
    expect_failure(lambda: backend.call('submit', **{**args, 'command':'echo different'}), 'different')
    timed = backend.call('submit', job_name='job-timeout', environment='esmfold2', command='sleep 60', timeout_seconds=2)
    timed = wait_job(backend, timed['id'])
    assert timed['state'] == 'timed_out', timed
    cancelled = backend.call('submit', job_name='cancel', environment='esmfold2', command='sleep 60', timeout_seconds=90)
    time.sleep(2)
    backend.call('cancel', job_id=cancelled['id'])
    assert wait_job(backend, cancelled['id'])['state'] == 'cancelled'
    # A short independent campaign expires with both running and queued GPU work.
    short = configured_sandbox(STATE_DIR, thread + '-deadline')
    short_timing = ThreadTiming(budget_seconds=12)
    short.register(short_timing)
    short.execute('echo retained > /workspace/retained.txt')
    running = short.call('submit', job_name='running', environment='esmfold2', command='sleep 60; touch /workspace/late', timeout_seconds=90)
    queued = short.call('submit', job_name='queued', environment='protenix', command='touch /workspace/late-queued', timeout_seconds=90)
    result = short.execute('sleep 60; touch /workspace/late-shell', timeout=60)
    assert result.exit_code == 124, result
    time.sleep(2)
    assert short.call('status', job_id=running['id'])['state'] == 'timed_out'
    assert short.call('status', job_id=queued['id'])['state'] == 'timed_out'
    expect_failure(lambda: short.execute('echo forbidden'), 'deadline')
    expect_failure(lambda: short.register(ThreadTiming(budget_seconds=100)), 'immutable')
    result = {'protocol_thread':thread, 'deadline_thread':short.id, 'checks':'passed',
        'idempotent_job':job['id'], 'timed_job':timed['id'], 'cancelled_job':cancelled['id'],
        'deadline_jobs':[running['id'],queued['id']], 'file_binary_bytes':len(data)}
    result['archives']=[backend.call('finalize'),short.call('finalize')]
    EVIDENCE.write_text(json.dumps(result, indent=2))
    print(json.dumps(result))


def recovery_start():
    result = json.loads(EVIDENCE.read_text()) if EVIDENCE.exists() else {}
    thread = 'recovery-' + uuid4().hex[:10]
    backend = configured_sandbox(STATE_DIR, thread)
    timing = ThreadTiming(budget_seconds=900)
    backend.register(timing)
    backend.write('/workspace/recovery.txt', 'persisted across restart')
    command = 'echo started >> /workspace/attempts.txt; sleep 90; echo finished >> /workspace/attempts.txt'
    job = backend.call('submit', job_name='survive-restart', environment='esmfold2', command=command, timeout_seconds=300)
    time.sleep(3)
    assert backend.call('status', job_id=job['id'])['state'] == 'running'
    result['recovery'] = {'thread':thread, 'timing':asdict(timing), 'job':job, 'command':command}
    EVIDENCE.write_text(json.dumps(result, indent=2))
    print('Restart the GPU supervisor now; running job:', job['id'])


def recovery_finish():
    evidence = json.loads(EVIDENCE.read_text())
    data = evidence['recovery']
    backend = configured_sandbox(STATE_DIR, data['thread'])
    backend.register(ThreadTiming(**data['timing']))
    assert backend.execute('cat /workspace/recovery.txt').output == 'persisted across restart'
    result = backend.call('status', job_id=data['job']['id'], wait_seconds=300)
    assert result['state'] == 'succeeded', result
    duplicate = backend.call('submit', job_name='survive-restart', environment='esmfold2', command=data['command'], timeout_seconds=300)
    assert duplicate['id'] == result['id']
    assert backend.execute('cat /workspace/attempts.txt').output == 'started\nfinished\n'
    data['verified'] = True
    data['archive'] = backend.call('finalize')
    EVIDENCE.write_text(json.dumps(evidence, indent=2))
    print('Worker restart adopted one running container; workspace, job identity, and timer survived')


def controller_deadline():
    from infra.checks.fixtures.controller_deadline import MARKER

    evidence = json.loads(EVIDENCE.read_text())
    thread = 'controller-deadline-' + uuid4().hex[:10]
    # A model may legitimately finish before a short deadline. Delay only its
    # native transport so this gate always exercises the real in-flight alarm.
    args = [sys.executable, '-m', 'infra.checks.fixtures.controller_deadline', '--thread', thread,
            '--max-steps', '100']
    first = subprocess.run([*args, '--time-budget-seconds', '10',
        'Infrastructure deadline control; no scientific designs.'], capture_output=True, text=True, timeout=45)
    assert first.returncode == 3, (first.returncode, first.stderr[-2000:])
    assert MARKER in first.stdout, 'Deadline expired before entering the native transport control'
    timer = (STATE_DIR / 'timers' / (thread + '.json')).read_text()
    start = time.monotonic()
    second = subprocess.run([*args, '--resume'], capture_output=True, text=True, timeout=30)
    assert second.returncode == 3, (second.returncode, second.stderr[-2000:])
    assert MARKER not in second.stdout, 'Expired resume reached the model transport'
    assert timer == (STATE_DIR / 'timers' / (thread + '.json')).read_text()
    evidence['controller_deadline'] = {'thread':thread, 'first_exit':first.returncode,
        'resume_exit':second.returncode, 'resume_seconds':time.monotonic()-start, 'timer_unchanged':True,
        'model_transport':'intercepted-delay', 'inflight_alarm_verified':True, 'paid_model_calls':0}
    EVIDENCE.write_text(json.dumps(evidence, indent=2))
    print(json.dumps(evidence['controller_deadline']))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('operation', choices=['protocol','recovery-start','recovery-finish','controller-deadline'])
    operation = parser.parse_args().operation
    {'protocol':protocol,'recovery-start':recovery_start,'recovery-finish':recovery_finish,'controller-deadline':controller_deadline}[operation]()
