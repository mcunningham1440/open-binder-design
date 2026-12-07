"""Single-host campaign sandbox: private HTTPS, durable GPU queue, enforced deadlines.

Trusted host service. Agent code runs only in Docker with no network, host credentials,
Docker socket, or access to this service's SQLite database. One GPU job at a time.
"""
import base64
from datetime import datetime
from contextlib import contextmanager
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import os
from pathlib import Path
import re
import shlex
import sqlite3
import ssl
import subprocess
import threading
import time

from langsmith import Client, traceable, tracing_context
from langsmith.run_helpers import get_tracing_context
from infra.image.esmfold2_patch import mount as esmfold2_mount
from evaluation.submission import public_contract

ROOT = Path(os.environ.get('CAMPAIGN_ROOT', '/opt/open-binder-design-models/campaigns'))
MODELS = Path('/opt/open-binder-design-models')
CONFIG = Path('/opt/open-binder-design/sandbox.json')
DATA = Path('/opt/open-binder-design/data')
IMAGES = {'esmfold2': 'open-binder-design-esmfold2:pinned', 'protenix': 'open-binder-design-protenix-v2:pinned'}
MODEL_ENV = {}
CPU_IMAGE = IMAGES['esmfold2']
LOCK = threading.RLock()
FINAL_LOCKS = {}
ACTIVE_EXECUTIONS = {}
SUBMISSION_AUDITS = set()
AUDIT_READY = set()  # Containers created by this service process, never orphaned execs.
SUBMISSION_AUDIT_SECONDS = 60
TERMINAL = {'succeeded', 'failed', 'cancelled', 'timed_out', 'interrupted'}
MONITORING_ERROR = 'Job monitoring unavailable: '
TRANSFER_LIMIT = 8 * 1024 * 1024
# Base64 expands an 8 MiB file to 10 2/3 MiB; leave room for JSON metadata.
TRANSFER_ENVELOPE_LIMIT = 12 * 1024 * 1024
EXEC_OUTPUT_LIMIT = 2 * 1024 * 1024


@contextmanager
def sandbox_tracing(thread, headers, **details):
    """Preserve the parent's campaign thread, separate from the sandbox identity."""
    with tracing_context(parent=headers):
        inherited = get_tracing_context().get('metadata') or {}
        campaign = inherited.get('campaign_id') or inherited.get('thread_id') or thread
        with tracing_context(metadata={'thread_id': campaign, 'campaign_id': campaign,
                'workspace_thread': thread, 'phase': inherited.get('phase', 'lifecycle'),
                'trace_kind': inherited.get('trace_kind', 'lifecycle'), **details}):
            yield


class JobStateUnavailable(RuntimeError):
    """Container state is uncertain; keep its identity and do not release the GPU."""


def docker(*args, check=True, timeout=45):
    try:
        result = subprocess.run(['docker', *args], capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        print(f'Docker {args[0]} exceeded its {timeout}s control timeout', flush=True)
        raise
    if check and result.returncode:
        raise RuntimeError(f'Docker {args[0]} failed: ' + (result.stderr or result.stdout)[-3000:])
    return result


@contextmanager
def database():
    with LOCK:
        conn = sqlite3.connect(ROOT / 'state.sqlite', timeout=30)
        conn.row_factory = sqlite3.Row
        try:
            with conn:
                yield conn
        finally:
            conn.close()


def identifier(value):
    if not isinstance(value, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', value):
        raise ValueError('Invalid identifier')
    return value


def campaign(thread, active=True):
    with database() as db:
        row = db.execute('SELECT * FROM campaigns WHERE thread=?', (identifier(thread),)).fetchone()
    if not row:
        raise ValueError('Campaign is not registered')
    with database() as db:
        closed = db.execute('SELECT campaign_end FROM finals WHERE thread=?', (thread,)).fetchone()
    if active and closed:
        raise ValueError('Campaign is finalized; execution and file changes are disabled')
    if active and thread in SUBMISSION_AUDITS:
        raise ValueError('Submission audit in progress; execution and file changes are temporarily disabled')
    if active and time.time() >= row['deadline']:
        raise ValueError('Campaign deadline reached; execution and file changes are disabled')
    result = dict(row)
    if closed and closed['campaign_end']:
        result['campaign_end'] = json.loads(closed['campaign_end'])
    return result


def workspace(thread):
    return ROOT / 'workspaces' / identifier(thread)


def cpu_name(thread):
    return 'obd-cpu-' + hashlib.sha256(thread.encode()).hexdigest()[:24]


def container_state(name, *, timeout=45):
    result = docker('inspect', '--format', '{{json .State}}', name, check=False, timeout=timeout)
    if result.returncode:
        detail = (result.stderr or result.stdout).strip()
        if re.fullmatch(r'(?:error(?: response from daemon)?: )?no such (?:object|container): '
                        + re.escape(name), detail, flags=re.IGNORECASE):
            return None
        raise JobStateUnavailable('Docker inspect failed: ' + detail[-1500:])
    try:
        state = json.loads(result.stdout)
        if not isinstance(state['Running'], bool) or not isinstance(state['Status'], str):
            raise ValueError('Invalid container state')
        return state
    except (ValueError, KeyError, TypeError) as exc:
        raise JobStateUnavailable('Invalid Docker inspect response') from exc


def common_args(thread, name, gpu=False, readonly=False):
    host_gib = int(next(line.split()[1] for line in Path('/proc/meminfo').read_text().splitlines() if line.startswith('MemTotal:'))) / 1024**2
    memory = str(max(4, int(host_gib * .8))) + 'g' if gpu else '4g'
    data = (workspace(thread) / 'evaluation-data' if (ROOT / 'control' / identifier(thread) / 'evaluation-data').is_file()
            else Path('/opt/open-binder-design/data'))
    args = ['--name', name, '--label', 'open-binder-design.campaign=' + thread,
        '--network', 'none', '--cap-drop', 'ALL', '--security-opt', 'no-new-privileges',
        '--pids-limit', '1024', '--memory', memory, '--memory-swap', memory,
        '--cpus', str(max(1, (os.cpu_count() or 4) - 2)) if gpu else '2', '--init', '--log-opt', 'max-size=8m', '--log-opt', 'max-file=1',
        '-v', f'{workspace(thread)}:/workspace' + (':ro' if readonly else ''), '-v', f'{data}:/data:ro',
        '-v', '/opt/open-binder-design/project/evaluation:/opt/evaluation:ro',
        '-v', f'{ROOT}/control/{thread}:/campaign-control:ro',
        '-w', '/workspace']
    if readonly:
        args += ['--read-only', '--tmpfs', '/tmp:rw,nosuid,nodev,size=256m']
    if (ROOT / 'control' / identifier(thread) / 'check-assets').is_file():
        args += ['--mount', 'type=bind,src=/opt/open-binder-design/checks,dst=/checks,readonly']
    if gpu:
        args += ['--gpus', 'all', '--shm-size', '2g',
            '-v', f'{MODELS}/weights:/weights:ro', '-v', f'{ROOT}/jit/{thread}:/jit']
    else:
        args += ['--runtime', 'runc', '-e', 'NVIDIA_VISIBLE_DEVICES=void', '-e', 'PYTHONPATH=/opt']
    return args


def ensure_cpu(thread):
    campaign(thread)
    with LOCK:
        name = cpu_name(thread)
        state = container_state(name)
        if not state or not state['Running']:
            docker('rm', '-f', name, check=False)
            docker('run', '-d', *common_args(thread, name), CPU_IMAGE, 'sleep', 'infinity')
    return name


# Run each shell in its own process group. Background children cannot survive a
# completed/timed-out execute call. Long tasks must use the durable job interface.
EXEC_WRAPPER = '''
import json,os,signal,subprocess,sys,threading,time
command,seconds,stdin,deadline,output_limit=json.load(sys.stdin)
seconds=min(seconds,deadline-time.time())
if seconds<=0 or os.path.exists('/campaign-control/finalized'):
    print(json.dumps({"output":"Campaign deadline reached","exit_code":124,"truncated":False}));sys.exit(0)
p=subprocess.Popen(['bash','-c',command],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,stdin=subprocess.PIPE,start_new_session=True)
chunks=[]; size=[0]
def drain():
    while True:
        chunk=p.stdout.read(65536)
        if not chunk: break
        room=max(0,output_limit-size[0])
        if room: chunks.append(chunk[:room])
        size[0]+=len(chunk)
def feed():
    try: p.stdin.write(stdin.encode()); p.stdin.close()
    except (BrokenPipeError,OSError): pass
reader=threading.Thread(target=drain,daemon=True); reader.start()
threading.Thread(target=feed,daemon=True).start()
limit=time.time()+seconds
try:
    while True:
        if os.path.exists('/campaign-control/finalized'):code=137;break
        remaining=limit-time.time()
        if remaining<=0:code=124;break
        try:code=p.wait(timeout=min(.25,remaining));break
        except subprocess.TimeoutExpired:pass
finally:
    try: os.killpg(p.pid,signal.SIGKILL)
    except ProcessLookupError: pass
    p.wait()
reader.join(timeout=2)
print(json.dumps({'output':b''.join(chunks).decode(errors='replace'),'exit_code':code,'truncated':size[0]>output_limit}))
'''



@traceable(name='sandbox.execute', run_type='tool')
def execute(thread, command, timeout=120, stdin="", *, output_limit=EXEC_OUTPUT_LIMIT):
    with LOCK:
        record = campaign(thread)
        ACTIVE_EXECUTIONS[thread] = ACTIVE_EXECUTIONS.get(thread, 0) + 1
    try:
        timeout = max(.01, min(float(timeout), 3600, record['deadline'] - time.time()))
        if not math.isfinite(timeout):
            raise ValueError('Invalid timeout')
        name = ensure_cpu(thread)
        result = subprocess.run(['docker', 'exec', '-i', name, 'python', '-c', EXEC_WRAPPER], input=json.dumps([command, timeout, stdin, record["deadline"], output_limit]), capture_output=True, text=True, timeout=timeout + 60)
        if result.returncode:
            code = 124 if time.time() >= record['deadline'] else result.returncode
            return {'output': result.stderr[-2000:] or 'Sandbox execution stopped', 'exit_code': code, 'truncated': False}
        return json.loads(result.stdout)
    finally:
        with LOCK:
            ACTIVE_EXECUTIONS[thread] -= 1


# Enforce GPU deadlines inside the container too. Docker control-plane stalls must
# not let scientific code run past the absolute campaign/job deadline.
GPU_WRAPPER = '''
import os,signal,subprocess,sys,time
command,deadline,cancelled=sys.argv[1],float(sys.argv[2]),sys.argv[3]
remaining=deadline-time.time()
if os.path.exists(cancelled):sys.exit(137)
if remaining<=0 or os.path.exists('/campaign-control/finalized'):sys.exit(124)
p=subprocess.Popen(['bash','-e','-o','pipefail','-c',command],start_new_session=True)
try:
    while True:
        if os.path.exists(cancelled) or os.path.exists('/campaign-control/finalized'):code=137;break
        remaining=deadline-time.time()
        if remaining<=0:code=124;break
        try:code=p.wait(timeout=min(.25,remaining));break
        except subprocess.TimeoutExpired:pass
finally:
    try:os.killpg(p.pid,signal.SIGKILL)
    except ProcessLookupError:pass
    p.wait()
sys.exit(code)
'''


def preparation_active():
    for path in Path('/proc').glob('[0-9]*/cmdline'):
        try:args=path.read_bytes().decode(errors='replace').split('\0')
        except (FileNotFoundError,PermissionError):continue
        if len(args)>1 and (any(x in args for x in ('infra.image.build.suite', 'infra.checks.readiness.models')) or
                args[1].endswith(('/suite.py', '/models.py', '/baseline.sh')) or
                (Path(args[0]).name=='docker' and args[1]=='build')):return True
    return False


def transfer(thread, path, content=None):
    # File access is performed INSIDE the sandbox, never by following an agent's
    # symlinks on the host. BaseSandbox large edits use persistent /tmp files too.
    script = '''import base64,json,pathlib,sys
p=pathlib.Path(PATH)
try:
 ACTION
except FileNotFoundError: print(json.dumps({'error':'file_not_found'}))
except IsADirectoryError: print(json.dumps({'error':'is_directory'}))
except PermissionError: print(json.dumps({'error':'permission_denied'}))
'''.replace('PATH', repr(path))
    if content is not None:
        # Limit transfers; scientific artifacts remain on the shared disk.
        data = base64.b64decode(content, validate=True)
        if len(data) > TRANSFER_LIMIT:
            raise ValueError('Upload exceeds 8 MiB; generate large artifacts in the sandbox')
        action = "p.parent.mkdir(parents=True,exist_ok=True); p.write_bytes(base64.b64decode(sys.stdin.read())); print('{}')"
    else:
        action = f"assert p.stat().st_size<={TRANSFER_LIMIT}, 'Download exceeds 8 MiB'; print(json.dumps({{'content':base64.b64encode(p.read_bytes()).decode()}}))"
    result = execute(thread, 'python -c ' + shlex.quote(script.replace('ACTION', action)),
                     stdin=content or '', output_limit=TRANSFER_ENVELOPE_LIMIT if content is None else EXEC_OUTPUT_LIMIT)
    if result['exit_code']:
        return {'error': result['output'][-1000:]}
    return json.loads(result['output'])


def job_record(thread, job_id):
    with database() as db:
        row = db.execute('SELECT * FROM jobs WHERE id=? AND thread=?', (identifier(job_id), thread)).fetchone()
    if not row:
        raise ValueError('Job does not belong to this campaign')
    return dict(row)


def monitoring_issue(record):
    if record['state'] in TERMINAL:
        return None
    # A queued job also needs to explain when the serialized worker is blocked.
    with database() as db:
        row = db.execute("SELECT id,detail FROM jobs WHERE state IN ('running','cancelling') AND detail LIKE ? ORDER BY created LIMIT 1",
                         (MONITORING_ERROR + '%',)).fetchone()
    return dict(row) if row else None


def public_job(record, log_timeout=2):
    result = {k: record[k] for k in ('id', 'state', 'environment', 'created', 'started', 'finished', 'exit_code', 'detail')}
    result.update({k: record[k] for k in ('launch_phase', 'launch_attempts', 'retry_at')})
    issue = monitoring_issue(record)
    if issue:
        result['monitoring_error'] = issue
    logs = ROOT / 'logs' / (record['id'] + '.log')
    try:
        if logs.exists():
            with logs.open('rb') as stream:
                stream.seek(max(0, logs.stat().st_size - 8000))
                result['logs'] = stream.read().decode(errors='replace')
        elif record['state'] == 'running' and not issue and log_timeout > 0:
            logs = docker('logs', '--tail', '30', 'obd-job-' + record['id'], timeout=log_timeout)
            result['logs'] = (logs.stdout + logs.stderr)[-8000:]
    except (OSError, subprocess.TimeoutExpired, RuntimeError) as exc:
        result['log_error'] = 'Log tail unavailable: ' + str(exc)[-500:]
    return result


def submit(params):
    thread = params['thread_id']
    campaign(thread)
    name = identifier(params['job_name'])
    environment = params['environment']
    if environment not in IMAGES:
        raise ValueError('Installed environments: ' + ', '.join(sorted(IMAGES)))
    timeout = params.get('timeout_seconds', 1800)
    if not isinstance(timeout, int) or not 1 <= timeout <= 3600:
        raise ValueError('Job timeout must be 1–3600 seconds')
    command = params['command']
    if not isinstance(command, str) or not command or len(command) > 100000:
        raise ValueError('Invalid command')
    job_id = hashlib.sha256(f'{thread}:{name}'.encode()).hexdigest()[:32]
    with database() as db:
        campaign(thread)  # Serialize admission with end_campaign's workspace closure.
        row = db.execute('SELECT * FROM jobs WHERE id=?', (job_id,)).fetchone()
        if row:
            if (row['environment'], row['command'], row['timeout']) != (environment, command, timeout):
                raise ValueError('Job name already used with different arguments')
        else:
            db.execute('INSERT INTO jobs(id,thread,environment,command,timeout,state,created,trace,job_name) VALUES(?,?,?,?,?,?,?,?,?)',
                (job_id, thread, environment, command, timeout, 'queued', time.time(), json.dumps(params.get('trace_headers', {})), name))
    return public_job(job_record(thread, job_id))


def fence_job(job):
    # Also stop a delayed Docker start from executing after cancellation/expiry.
    path = ROOT / 'control' / job['thread'] / ('cancelled-' + job['id'])
    path.parent.mkdir(parents=True, exist_ok=True)
    path.touch()


def end_job(job, state, code, detail, *, stopped=False):
    name = 'obd-job-' + job['id']
    if not stopped:
        fence_job(job)
        observed = container_state(name)
        if observed and observed['Running']:
            docker('stop', '-t', '1', name, check=False)
            observed = container_state(name)
            if observed and observed['Running']:
                raise JobStateUnavailable('Container is still running after stop; retaining GPU ownership')
    # Confirmed exit is durable before optional logs/cleanup. A failure below must
    # never hide completion or authorize another GPU job while this one runs.
    with database() as db:
        current = db.execute('SELECT state FROM jobs WHERE id=?', (job['id'],)).fetchone()
        if current['state'] in TERMINAL:
            return
        if current['state'] in ('cancelled', 'cancelling'):
            state, code, detail = 'cancelled', 137, 'Cancelled by controller'
        db.execute('UPDATE jobs SET state=?,exit_code=?,detail=?,finished=? WHERE id=?',
            (state, code, detail, time.time(), job['id']))
    try:
        result = docker('logs', name, timeout=2)
        (ROOT / 'logs' / (job['id'] + '.log')).write_text((result.stdout + result.stderr)[-8*1024*1024:])
    except (OSError, subprocess.TimeoutExpired, RuntimeError) as exc:
        warning = 'Log collection unavailable: ' + str(exc)[-500:]
        with database() as db:
            db.execute("UPDATE jobs SET detail=detail || ? WHERE id=?", ('; ' + warning, job['id']))
    try:
        docker('rm', '-f', name, timeout=2)
    except (OSError, subprocess.TimeoutExpired, RuntimeError) as exc:
        print('Stopped container cleanup deferred for ' + job['id'] + ': ' + str(exc)[-500:], flush=True)


def create_job(job, record):
    """Create only; repeating the same Docker name cannot execute scientific code."""
    thread = job['thread']
    name = 'obd-job-' + job['id']
    gpu_cap = subprocess.check_output(['nvidia-smi', '--query-gpu=compute_cap', '--format=csv,noheader'], text=True, timeout=15).strip()
    env = {'HF_HOME': '/weights/esmfold2', 'HF_HUB_OFFLINE': '1', 'TRANSFORMERS_OFFLINE': '1',
        'ESMCFOLD_CCD_PATH': '/weights/esmfold2/hub/models--biohub--ESMFold2/snapshots/1ebf0e3481a5184eb6171d40615c79e384b48796/ccd.pkl',
        'ESMFOLD2_OPT_REQUIRE_FAST_ENV': '1', 'MODEL_OPT_JIT_ROOT': '/jit',
        'PROTENIX_ROOT_DIR': '/weights/protenix', 'TORCH_EXTENSIONS_DIR': '/jit/protenix-sm' + gpu_cap.replace('.', ''),
        'TORCH_CUDA_ARCH_LIST': gpu_cap, 'TRITON_CACHE_DIR': '/jit/triton-' + job['environment'],
        'CUDA_CACHE_PATH': '/jit/cuda', 'MAX_JOBS': '4', 'JOB_ID': job['id']}
    env.update(MODEL_ENV.get(job['environment'], {}))
    args = common_args(thread, name, gpu=True)
    if job['environment'] == 'esmfold2':
        args += ['--mount', esmfold2_mount()]
    for key, value in env.items():
        args += ['-e', key + '=' + value]
    with database() as db:
        db.execute('UPDATE jobs SET launch_attempts=launch_attempts+1 WHERE id=?', (job['id'],))
    # Never hold the SQLite/status lock across a slow Docker request. Cancellation
    # is fenced inside the container, and start rechecks the saved job/deadline.
    result = docker('create', *args, IMAGES[job['environment']], 'python', '-c', GPU_WRAPPER,
        job['command'], str(min(record['deadline'], job['started'] + job['timeout'])),
        '/campaign-control/cancelled-' + job['id'], check=False)
    if result.returncode:
        # A lost create response can leave the same name reserved by Docker.
        # Reconcile it on the next pass instead of deleting or renaming it.
        raise JobStateUnavailable('Docker create failed: ' + (result.stderr or result.stdout)[-1500:])


@traceable(name='gpu.execute', run_type='tool')
def run_job(job):
    thread = job['thread']
    record = campaign(thread, active=False)
    name = 'obd-job-' + job['id']
    if job['state'] == 'queued':
        with database() as db:
            latest = db.execute('SELECT state FROM jobs WHERE id=?', (job['id'],)).fetchone()
            if latest['state'] != 'queued':
                return
            job['started'] = time.time()
            db.execute("UPDATE jobs SET state='running',started=?,launch_phase='create' WHERE id=?", (job['started'], job['id']))
    # A service restart adopts the existing container instead of replaying its code.
    while True:
        current = job_record(thread, job['id'])
        if current['state'] in TERMINAL:
            return
        if current['state'] in ('cancelled', 'cancelling'):
            end_job(job, 'cancelled', 137, 'Cancelled by controller')
            return
        state = container_state(name)
        limit=min(record['deadline'],job['started']+job['timeout'])
        if state and not state['Running'] and state['Status']!='created':
            code=state['ExitCode']
            # Docker emits nanoseconds; Ubuntu's Python 3.10 accepts microseconds.
            stamp=re.sub(r'(\.\d{6})\d+',r'\1',state['FinishedAt'])
            finished=datetime.fromisoformat(stamp.replace('Z','+00:00')).timestamp()
            timed_out=code==124 or finished>limit
            end_job(job,'timed_out' if timed_out else 'succeeded' if code==0 else 'failed',code,
                'Campaign or job deadline' if timed_out else 'OOM killed' if state.get('OOMKilled') else state.get('Error',''), stopped=True)
            return
        if time.time()>=limit:
            end_job(job,'timed_out',124,'Campaign or job deadline')
            return
        if current['launch_phase'] == 'create':
            if not state:
                create_job(job, record)
                continue
            if state['Status'] == 'created':
                with database() as db:
                    latest = db.execute('SELECT state FROM jobs WHERE id=?', (job['id'],)).fetchone()
                    closed = db.execute('SELECT 1 FROM finals WHERE thread=?', (thread,)).fetchone()
                    if latest['state'] != 'running' or closed or time.time() >= limit:
                        continue
                    # Commit BEFORE issuing start. Once requested, never replay it:
                    # a timed-out request may still start and finish a short job.
                    db.execute("UPDATE jobs SET launch_phase='start' WHERE id=?", (job['id'],))
                result = docker('start', name, check=False)
                if result.returncode:
                    raise JobStateUnavailable('Docker start failed; awaiting reconciliation: ' + (result.stderr or result.stdout)[-1500:])
                with database() as db:
                    db.execute("UPDATE jobs SET launch_phase='started',retry_at=0 WHERE id=?", (job['id'],))
                continue
        if current['launch_phase'] == 'start' and (not state or state['Status'] == 'created'):
            raise JobStateUnavailable('Docker start outcome is uncertain; retaining identity until observed or deadline')
        if not state or state['Status']=='created':
            end_job(job,'interrupted',None,'Worker interrupted before container start; use a new job name to retry', stopped=True)
            return
        with database() as db:
            db.execute("UPDATE jobs SET launch_phase='started',retry_at=0,detail='' WHERE id=? AND state='running' "
                       "AND (launch_phase IS NOT 'started' OR retry_at!=0 OR detail LIKE ?)",
                       (job['id'], MONITORING_ERROR + '%'))
        time.sleep(.25)


def worker():
    while True:
        with database() as db:
            row = db.execute("SELECT * FROM jobs WHERE state IN ('running','cancelling','queued') ORDER BY CASE WHEN state='queued' THEN 1 ELSE 0 END,created LIMIT 1").fetchone()
        if row:
            job = dict(row)
            limit = min(campaign(job['thread'], active=False)['deadline'], (job['started'] or time.time()) + job['timeout'])
            if job['state'] == 'running' and time.time() < min(job['retry_at'], limit):
                time.sleep(.25)
                continue
            try:
                try:
                    with sandbox_tracing(job['thread'], json.loads(job['trace']), job_id=job['id'], operation='gpu.execute'):
                        run_job(job)
                except (subprocess.TimeoutExpired, JobStateUnavailable):
                    raise
                except Exception as exc:
                    end_job(job, 'failed', None, str(exc)[-1500:])
            except (subprocess.TimeoutExpired, JobStateUnavailable) as exc:
                # The Docker daemon may still be processing the request. Keep the
                # durable job identity and adopt its existing container on retry.
                with database() as db:
                    attempts = db.execute('SELECT launch_attempts FROM jobs WHERE id=?', (job['id'],)).fetchone()[0]
                    delay = min(30, 2 ** min(attempts, 5))
                    db.execute("UPDATE jobs SET detail=?,retry_at=? WHERE id=? AND state IN ('running','cancelling')",
                               (MONITORING_ERROR + str(exc)[-1500:], time.time() + delay, job['id']))
                print(f'Docker state unavailable; preserving job {job["id"]}; retry in {delay}s: {str(exc)[-500:]}',flush=True)
        time.sleep(.25)


def deadlines():
    audits_removed = set()  # Closed identities cannot reopen; recheck after service restart.
    while True:
        with database() as db:
            expired = db.execute('SELECT thread FROM campaigns WHERE deadline<=?', (time.time(),)).fetchall()
            for row in expired:
                db.execute("UPDATE jobs SET state='timed_out',finished=?,exit_code=124,detail='Campaign deadline before start' WHERE thread=? AND state='queued'", (time.time(), row['thread']))
            closed = db.execute('SELECT thread FROM campaigns JOIN submission_contracts USING(thread) '
                'WHERE deadline<=? OR thread IN (SELECT thread FROM finals)', (time.time(),)).fetchall()
        for row in expired:
            name = cpu_name(row['thread'])
            try:
                if container_state(name):
                    docker('rm', '-f', name, check=False)
            except (subprocess.TimeoutExpired, JobStateUnavailable):
                # Container wrappers enforce deadlines independently; retry host
                # cleanup without restarting a healthy worker during a Docker outage.
                pass
        for row in closed:
            if row['thread'] in audits_removed:
                continue
            lock = final_lock(row['thread'])
            if not lock.acquire(blocking=False):
                continue  # The audit wrapper enforces expiry while an exec finishes.
            try:
                if container_state(audit_name(row['thread']), timeout=5):
                    remove_audit(row['thread'])
                audits_removed.add(row['thread'])
            except (subprocess.TimeoutExpired, JobStateUnavailable):
                pass  # Retry cleanup without losing the accepted receipt or worker.
            finally:
                lock.release()
        time.sleep(.25)


def final_lock(thread):
    with LOCK:
        return FINAL_LOCKS.setdefault(thread, threading.Lock())


def audit_name(thread):
    return 'obd-audit-' + hashlib.sha256(thread.encode()).hexdigest()[:24]


def remove_audit(thread):
    """Called under the per-thread final lock; failed removal must block reuse."""
    AUDIT_READY.discard(thread)
    name = audit_name(thread)
    result = docker('rm', '-f', name, check=False, timeout=5)
    if result.returncode and container_state(name, timeout=5):
        raise JobStateUnavailable('Audit container removal is unconfirmed; retry cleanup')


def ensure_audit(thread):
    """Reuse a sealed idle container only within this sandbox-service lifetime."""
    name = audit_name(thread)
    state = container_state(name, timeout=5) if thread in AUDIT_READY else None
    if not state or not state['Running']:
        # A service restart may leave an exec alive. Never adopt that container.
        remove_audit(thread)
        docker('run', '-d', *common_args(thread, name, readonly=True), CPU_IMAGE,
               'sleep', 'infinity', timeout=10)
        AUDIT_READY.add(thread)
    return name


def audit_submission(thread, record, contract):
    """Fresh isolated Python in the sealed CPU container; never run agent code."""
    command = "python -I -c " + shlex.quote(
        "import json,sys; sys.path.insert(0,'/opt'); from evaluation.submission import audit; "
        "print(json.dumps(audit('/workspace',json.load(sys.stdin),'/data/target')))")
    started = time.monotonic()
    try:
        name = ensure_audit(thread)
        seconds = max(.01, min(SUBMISSION_AUDIT_SECONDS - (time.monotonic() - started),
                               record['deadline'] - time.time()))
        result = subprocess.run(['docker', 'exec', '-i', name, 'python', '-I', '-c', EXEC_WRAPPER],
            input=json.dumps([command, seconds, json.dumps(contract), record['deadline'], 16384]),
            capture_output=True, text=True, timeout=seconds + 10)
        if result.returncode:
            raise ValueError('CPU audit container failed; inspect sandbox readiness and retry')
        execution = json.loads(result.stdout)
        if execution['exit_code']:
            raise ValueError('CPU audit did not finish successfully within its limit/deadline; repair outputs or retry')
        validation = json.loads(execution['output'])
        if execution['truncated'] or type(validation.get('ok')) is not bool:
            raise ValueError('Invalid CPU audit response; retry before ending')
        validation['wall_seconds'] = round(time.monotonic() - started, 6)
        return validation
    except Exception:
        # A lost exec response may leave a parser alive; discard its tmpfs and
        # processes before any later attempt can reuse this identity.
        remove_audit(thread)
        raise


def end_campaign(thread, reason):
    """Fence mutations, audit deliverables, then durably accept a final-hour stop."""
    lock = final_lock(thread)
    if not lock.acquire(blocking=False):
        return {'rejected': 'Submission audit or finalization already in progress; retry after it finishes.'}
    try:
        return end_campaign_locked(thread, reason)
    finally:
        with LOCK:
            SUBMISSION_AUDITS.discard(thread)
        lock.release()


def end_campaign_locked(thread, reason):
    with database() as db:
        record = campaign(thread, active=False)
        if record.get('campaign_end'):
            return {'campaign_end': record['campaign_end']}
        if db.execute('SELECT 1 FROM finals WHERE thread=?', (thread,)).fetchone():
            return {'rejected': 'Campaign is already finalized.'}
        now = time.time()
        if now < record['started'] or not 0 < record['deadline'] - now <= 3600:
            return {'rejected': 'end_campaign is available only during the final 60 minutes before the deadline.'}
        if not isinstance(reason, str) or not reason.strip() or len(reason) > 2000:
            return {'rejected': 'Provide a brief nonempty reason (at most 2000 characters).'}
        if ACTIVE_EXECUTIONS.get(thread):
            return {'rejected': 'CPU execution or file transfer is still in progress; wait for completion.'}
        jobs = db.execute("SELECT id,state FROM jobs WHERE thread=? AND state NOT IN "
                          "('succeeded','failed','cancelled','timed_out','interrupted')", (thread,)).fetchall()
        if jobs:
            return {'rejected': 'Inspect or cancel outstanding GPU jobs and wait for confirmed terminal state: '
                    + ', '.join(row['id'] + ' (' + row['state'] + ')' for row in jobs)}
        row = db.execute('SELECT contract FROM submission_contracts WHERE thread=?', (thread,)).fetchone()
        if not row:
            return {'rejected': 'Submission validation metadata is missing; resume the controller to register its frozen design count and target before ending.'}
        contract = json.loads(row['contract'])
        SUBMISSION_AUDITS.add(thread)
    # Parsing cannot hold the global database/worker lock. Admission checks above
    # and campaign()'s audit fence serialize all CPU/file/GPU mutations.
    try:
        validation = audit_submission(thread, record, contract)
    except (ValueError, OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
        return {'rejected': 'Early termination rejected: ' + str(exc)[:700]
                + '. No stop was accepted; your original deadline still applies.'}
    if not validation['ok']:
        return {'rejected': f"Early termination rejected: {validation['error_count']} submission error(s).\n"
                + '\n'.join(validation['errors'])
                + '\nRepair the outputs and retry end_campaign. No stop was accepted; your original deadline still applies.'}
    with database() as db:
        now = time.time()
        if not 0 < record['deadline'] - now <= 3600:
            return {'rejected': 'Campaign deadline reached during submission validation; no early stop was accepted.'}
        receipt = dict(thread=thread, reason=reason.strip(), accepted_at=now, started_at=record['started'],
                       budget_seconds=record['budget'], deadline=record['deadline'], submission_validation=validation)
        db.execute('INSERT INTO finals(thread,campaign_end) VALUES(?,?)', (thread, json.dumps(receipt)))
    # The database closure is authoritative. Initialization restores this marker
    # after a crash between commit and touch; registration recovers the receipt.
    (ROOT / 'control' / thread / 'finalized').touch()
    return {'campaign_end': receipt}


def finalize(thread, *, archive_scope='workspace'):
    with final_lock(thread):
        return finalize_locked(thread, archive_scope=archive_scope)


def finalize_locked(thread, *, archive_scope='workspace'):
    """Quiesce the workspace, then archive without dereferencing agent symlinks."""
    import boto3
    if archive_scope not in ('workspace', 'submission'):
        raise ValueError('Unknown final archive scope')
    remove_audit(thread)  # Also clean up when returning an already-saved archive.
    archive=ROOT/'finals'/(identifier(thread)+'.tar.gz')
    with database() as db:
        row=db.execute('SELECT result,archive_scope FROM finals WHERE thread=?',(thread,)).fetchone()
        if row and row['result']:return json.loads(row['result'])
        db.execute('INSERT OR IGNORE INTO finals(thread) VALUES(?)',(thread,))
        # Freeze scope before compression/upload. Retries keep the first scope;
        # a pre-upgrade tarball without a scope is the original full workspace.
        if row and row['archive_scope']:
            archive_scope=row['archive_scope']
        elif archive.exists():
            archive_scope='workspace'
        db.execute('UPDATE finals SET archive_scope=? WHERE thread=?',(archive_scope,thread))
        db.execute("UPDATE jobs SET state='cancelled',finished=?,exit_code=137,detail='Campaign finalized' WHERE thread=? AND state='queued'",(time.time(),thread))
        db.execute("UPDATE jobs SET state='cancelling' WHERE thread=? AND state='running'",(thread,))
    control=ROOT/'control'/thread;control.mkdir(parents=True,exist_ok=True)
    (control/'finalized').touch()
    docker('rm','-f',cpu_name(thread),check=False)
    campaign_end = campaign(thread, active=False).get('campaign_end')
    if campaign_end:
        cpu = container_state(cpu_name(thread))
        if cpu and cpu['Running']:
            raise RuntimeError('CPU execution has not stopped; retain workspace and retry finalization')
    with database() as db:
        jobs=db.execute("SELECT * FROM jobs WHERE thread=? AND state='cancelling'",(thread,)).fetchall()
    for job in jobs:docker('stop','-t','1','obd-job-'+job['id'],check=False)
    destination=ROOT/'finals';destination.mkdir(exist_ok=True)
    if not archive.exists():
        temp=archive.with_suffix('.tmp')
        from infra.runtime.archive import compressed_tar
        paths=['.']
        if archive_scope == 'submission':
            outputs=workspace(thread)/'outputs'
            paths=['./outputs'] if outputs.exists() or outputs.is_symlink() else ['--files-from','/dev/null']
        compressed_tar(temp, ['-C', str(workspace(thread)), *paths], verify=True)
        temp.replace(archive)
    digest=hashlib.sha256()
    with archive.open('rb') as stream:
        for chunk in iter(lambda:stream.read(1024*1024),b''):digest.update(chunk)
    key='jobs/campaign-finals/'+thread+'/'+digest.hexdigest()+'.tar.gz'
    boto3.client('s3',region_name=SETTINGS['Region']).upload_file(str(archive),SETTINGS['Bucket'],key)
    result=dict(artifact='s3://'+SETTINGS['Bucket']+'/'+key,sha256=digest.hexdigest(),
                finalized_at=time.time(),archive_scope=archive_scope)
    if campaign_end:
        result['campaign_end'] = campaign_end
    with database() as db:db.execute('UPDATE finals SET result=? WHERE thread=?',(json.dumps(result),thread))
    return result


@traceable(name='sandbox.request', run_type='tool')
def dispatch(operation, params):
    thread = identifier(params['thread_id'])
    if operation == 'register':
        # Only the trusted check driver can request this mount, before execution.
        # Normal controller registrations omit it; resumes retain the selection.
        check_assets = params.get('check_assets')
        if check_assets is not None and type(check_assets) is not bool:
            raise ValueError('check_assets must be a boolean')
        count = params.get('num_designs')
        if count is not None and (type(count) is not int or count < 1):
            raise ValueError('num_designs must be a positive integer')
        check_marker = ROOT / 'control' / thread / 'check-assets'
        start, budget = float(params['started_at']), float(params['budget_seconds'])
        if not math.isfinite(start) or not math.isfinite(budget) or budget <= 0 or start > time.time() + 30:
            raise ValueError('Invalid campaign timing')
        with database() as db:
            row = db.execute('SELECT * FROM campaigns WHERE thread=?', (thread,)).fetchone()
            if row and (row['started'], row['budget']) != (start, budget):
                raise ValueError('Campaign timing is immutable')
            if row and check_assets is not None and check_assets != check_marker.is_file():
                raise ValueError('Campaign check-asset access is immutable')
            if not row:
                if preparation_active():raise ValueError('Model image preparation is active; start a new campaign after it completes')
                if check_marker.exists():raise ValueError('Unregistered check-asset marker requires inspection')
                (ROOT/'control'/thread).mkdir(parents=True,exist_ok=True)
                workspace(thread).mkdir(parents=True, exist_ok=True)
                (ROOT / 'jit' / thread).mkdir(parents=True, exist_ok=True)
                if check_assets:
                    if not Path('/opt/open-binder-design/checks/fixtures/prediction_commands.md').is_file():
                        raise ValueError('Infrastructure check assets are not staged')
                    check_marker.touch()
                db.execute('INSERT INTO campaigns VALUES(?,?,?,?)', (thread, start, budget, start + budget))
            saved = db.execute('SELECT contract FROM submission_contracts WHERE thread=?', (thread,)).fetchone()
            if saved and count is not None and json.loads(saved['contract'])['num_designs'] != count:
                raise ValueError('Campaign submission design count is immutable')
            if not saved and count is not None and not db.execute('SELECT 1 FROM finals WHERE thread=?', (thread,)).fetchone():
                contract = public_contract(count, DATA / 'target')
                db.execute('INSERT INTO submission_contracts VALUES(?,?)', (thread, json.dumps(contract, sort_keys=True)))
        # Docker work must not hold the global DB/worker lock. A concurrent audit
        # or finalization already owns this container, so registration needn't wait.
        lock = final_lock(thread)
        if lock.acquire(blocking=False):
            try:
                with database() as db:
                    warm = db.execute('SELECT 1 FROM submission_contracts JOIN campaigns USING(thread) '
                        'WHERE thread=? AND deadline>? AND NOT EXISTS '
                        '(SELECT 1 FROM finals WHERE thread=?)', (thread, time.time(), thread)).fetchone()
                if warm:
                    ensure_audit(thread)
            finally:
                lock.release()
        return campaign(thread, active=False)
    record = campaign(thread, active=operation not in ('status', 'job_notices', 'cancel', 'finalize', 'end_campaign'))
    if operation == 'end_campaign':
        return end_campaign(thread, params.get('reason'))
    if operation == 'job_notices':
        notified = params.get('notified_ids', [])
        if not isinstance(notified, list):
            raise ValueError('notified_ids must be a list of job identifiers')
        notified = {identifier(value) for value in notified}
        pending = []
        # Read saved terminal states only: no Docker inspection or log retrieval.
        # The controller checkpoints delivery with its model reply, not this read.
        with database() as db:
            for row in db.execute("SELECT id,job_name,state,exit_code FROM jobs WHERE thread=? "
                                  "AND state IN ('failed','timed_out','interrupted','succeeded') "
                                  "ORDER BY state='succeeded',finished,id", (thread,)):
                if row['id'] not in notified:
                    pending.append(dict(row))
                    if len(pending) == 6:
                        break
        return {'jobs': pending[:5], 'more': len(pending) > 5}
    if operation == 'finalize':
        return finalize(thread, archive_scope=params.get('archive_scope','workspace'))
    if operation == 'execute':
        return execute(thread, params['command'], params.get('timeout', 120))
    if operation in ('upload', 'download'):
        return transfer(thread, params['path'], params.get('content'))
    if operation == 'submit':
        return submit(params)
    if operation == 'status':
        requested = params.get('wait_seconds', 0)
        if type(requested) is not int or requested < 0:
            raise ValueError('wait_seconds must be a nonnegative integer')
        started = time.monotonic()
        until = started + min(300, requested)
        while True:
            job = job_record(thread, params['job_id'])
            issue = monitoring_issue(job)
            deadline = record['deadline']
            reason = 'campaign_deadline'
            if job['started'] is not None and job['started'] + job['timeout'] < deadline:
                deadline = job['started'] + job['timeout']
                reason = 'job_deadline'
            remaining = min(until - time.monotonic(), deadline - time.time())
            if job['state'] in TERMINAL:
                reason = 'terminal'
            elif issue:
                reason = 'monitoring_error'
            elif time.time() >= deadline:
                pass
            elif time.monotonic() >= until:
                reason = 'wait_elapsed'
            else:
                time.sleep(max(0, min(.5, remaining)))
                continue
            result = public_job(job, log_timeout=0 if issue else min(2, max(0, deadline - time.time())))
            if issue:
                result['monitoring_error'] = issue
            result.update(wait_reason=reason, waited_seconds=round(time.monotonic() - started, 3),
                          wait_limit_seconds=min(300, requested))
            return result
    if operation == 'cancel':
        job = job_record(thread, params['job_id'])
        fence_job(job)
        with database() as db:
            db.execute("UPDATE jobs SET state=CASE WHEN state='queued' THEN 'cancelled' ELSE 'cancelling' END, exit_code=137,finished=CASE WHEN state='queued' THEN ? ELSE NULL END,detail='Cancelled by controller' WHERE id=? AND state IN ('queued','running')", (time.time(), job['id']))
        # Stop promptly, leaving logs for the worker to harvest (also on restart).
        if job['state'] in ('running', 'cancelling'):
            docker('stop', '-t', '1', 'obd-job-' + job['id'], check=False)
        return public_job(job_record(thread, job['id']))
    raise ValueError('Unknown operation')


def durable_dispatch(operation, params):
    """Never replay an execution whose outcome was lost before checkpointing.

    A running receipt after a crash is deliberately uncertain, not an invitation
    to replay arbitrary shell code. The agent can inspect effects with a new call.
    """
    key = params.get('request_id')
    if not key or operation not in ('execute', 'upload', 'submit', 'cancel'):
        return dispatch(operation, params)
    identifier(key)
    thread = identifier(params['thread_id'])
    digest = hashlib.sha256(json.dumps([operation, {k:v for k,v in params.items()
        if k not in ('trace_headers', 'request_id')}], sort_keys=True).encode()).hexdigest()
    with database() as db:
        row = db.execute('SELECT * FROM requests WHERE thread=? AND id=?', (thread, key)).fetchone()
        if row:
            if row['digest'] != digest:
                raise ValueError('Request identity reused with changed arguments; inspect state')
            if row['state'] == 'done':
                return json.loads(row['result'])
            raise ValueError('Earlier request outcome is uncertain or still running; inspect its effects with a new tool call before retrying')
        db.execute('INSERT INTO requests VALUES(?,?,?,?,?)', (thread, key, digest, 'running', None))
    # An exception leaves an uncertain receipt; no automatic shell replay.
    result = dispatch(operation, params)
    with database() as db:
        db.execute("UPDATE requests SET state='done',result=? WHERE thread=? AND id=?", (json.dumps(result), thread, key))
    return result


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass  # Do not log request headers or authentication material.

    def do_POST(self):
        if not hmac.compare_digest(self.headers.get('Authorization', ''), 'Bearer ' + SETTINGS['token']):
            data = b'{"error":"Unauthorized sandbox request"}'
            self.send_response(403)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            return
        try:
            size = int(self.headers.get('Content-Length', '0'))
            if not 0 < size <= TRANSFER_ENVELOPE_LIMIT:
                raise ValueError('Request exceeds limit')
            params = json.loads(self.rfile.read(size))
            with sandbox_tracing(params.get('thread_id'), params.get('trace_headers'), operation=self.path.strip('/')):
                result = durable_dispatch(self.path.strip('/'), params)
            code = 200
        except Exception as exc:
            result, code = {'error': str(exc)}, 400
        data = json.dumps(result).encode()
        self.send_response(code)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass


def initialize_state():
    """Create or reopen the durable queue and restore finalization markers."""
    ROOT.mkdir(parents=True, exist_ok=True)
    (ROOT / 'logs').mkdir(exist_ok=True)
    with database() as db:
        db.executescript('''
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS campaigns(thread TEXT PRIMARY KEY,started REAL,budget REAL,deadline REAL);
            CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY,thread TEXT,environment TEXT,command TEXT,
                timeout INTEGER,state TEXT,created REAL,started REAL,finished REAL,exit_code INTEGER,detail TEXT DEFAULT '',trace TEXT);
            CREATE TABLE IF NOT EXISTS finals(thread TEXT PRIMARY KEY,result TEXT);
            CREATE TABLE IF NOT EXISTS requests(thread TEXT,id TEXT,digest TEXT,state TEXT,result TEXT,PRIMARY KEY(thread,id));
            CREATE TABLE IF NOT EXISTS submission_contracts(thread TEXT PRIMARY KEY,contract TEXT NOT NULL);
        ''')
        # Existing running rows have unknown launch history: never recreate them.
        columns = {row['name'] for row in db.execute('PRAGMA table_info(jobs)')}
        for name, declaration in (('launch_phase', 'TEXT'), ('launch_attempts', 'INTEGER NOT NULL DEFAULT 0'),
                                  ('retry_at', 'REAL NOT NULL DEFAULT 0'), ('job_name', 'TEXT')):
            if name not in columns:
                db.execute(f'ALTER TABLE jobs ADD COLUMN {name} {declaration}')
        final_columns = {row['name'] for row in db.execute('PRAGMA table_info(finals)')}
        for name in ('campaign_end', 'archive_scope'):
            if name not in final_columns:
                db.execute(f'ALTER TABLE finals ADD COLUMN {name} TEXT')
    with database() as db:
        for row in db.execute('SELECT thread FROM campaigns'):
            control=ROOT/'control'/row['thread'];control.mkdir(parents=True,exist_ok=True)
            if db.execute('SELECT 1 FROM finals WHERE thread=?',(row['thread'],)).fetchone():
                (control/'finalized').touch()


if __name__ == '__main__':
    import boto3
    SETTINGS = json.loads(CONFIG.read_text())
    registry = MODELS / 'suite/registry.json'
    if registry.exists():
        installed = json.loads(registry.read_text())
        for name, item in installed['models'].items():
            IMAGES[name] = item['image_id']
            MODEL_ENV[name] = item['env']
        CPU_IMAGE = installed.get('cpu_image', CPU_IMAGE)
    secret = boto3.client('secretsmanager', region_name=SETTINGS['Region']).get_secret_value(SecretId=SETTINGS['SecretArn'])
    os.environ.update(json.loads(secret['SecretString']))
    from agent.tracing import activate_project
    activate_project(SETTINGS)
    os.environ['LANGSMITH_TRACING'] = 'true'
    os.environ['LANGSMITH_TRACING_SAMPLING_RATE'] = '1.0'
    initialize_state()
    # Do not silently lose enforcement/scheduling if a supervisor thread fails.
    def fatal_thread(args):
        print(f'Supervisor thread failed: {args.exc_type.__name__}', flush=True)
        os._exit(1)  # systemd restarts us and adopts durable jobs.
    threading.excepthook = fatal_thread
    threading.Thread(target=worker, daemon=True).start()
    threading.Thread(target=deadlines, daemon=True).start()
    server = ThreadingHTTPServer(('0.0.0.0', 8443), Handler)
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain('/opt/open-binder-design/server.crt', '/opt/open-binder-design/server.key')
    server.socket = tls.wrap_socket(server.socket, server_side=True)
    try:
        server.serve_forever()
    finally:
        Client().flush(timeout=10)
