"""CPU-only Docker transport and real sandbox service for offline job scenarios."""
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import signal
import shlex
import socket
import subprocess
import sys
import threading
import time

from infra.runtime import sandbox


class CpuDocker:
    """Only the Docker operations exercised by this sandbox, with real CPU children."""

    def __init__(self, root):
        self.root, self.containers = root, {}
        self.real_run = subprocess.run
        (root / 'cpu-logs').mkdir(exist_ok=True)
        (root / 'cpu-containers').mkdir(exist_ok=True)
        for path in (root / 'cpu-containers').glob('*.json'):
            self.containers[path.stem] = {**json.loads(path.read_text()), 'done': threading.Event()}

    def persist(self, name):
        item = self.containers[name]
        (self.root / 'cpu-containers' / (name + '.json')).write_text(json.dumps(
            {key: item[key] for key in ('command', 'deadline', 'cwd', 'cancelled', 'state', 'kind') if key in item}))

    def stop(self, item):
        process = item.get('process')
        if process:
            if process.poll() is None:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass  # Completion can win the stop race.
            item['done'].wait(3)

    def run(self, args, **kwargs):
        if args[0] == 'nvidia-smi':
            return subprocess.CompletedProcess(args, 0, '9.0\n', '')
        if args[0] != 'docker':
            raise AssertionError('Unexpected external command: ' + str(args))
        op, name = args[1], args[-1]
        if op == 'exec' and args[3].startswith('obd-audit-'):
            # Reused sealed container, fresh real Python process for every audit.
            name = args[3]
            with (self.root / 'docker-calls.jsonl').open('a') as log:
                log.write(json.dumps({'op': op, 'name': name, 'at': time.time()}) + '\n')
            item = self.containers.get(name)
            if not item or not item['state']['Running']:
                return subprocess.CompletedProcess(args, 1, '', 'Audit container is not running')
            assert args[4:8] == ['python', '-I', '-c', sandbox.EXEC_WRAPPER]
            cwd = Path(item['cwd'])
            marker = self.root / 'audit-started'
            marker.touch()
            fault = self.root / 'fault-audit'
            if fault.exists() and fault.read_text() == 'lost':
                raise subprocess.TimeoutExpired(args, .01)
            until = time.monotonic() + 3
            while fault.exists() and time.monotonic() < until:
                time.sleep(.01)
            payload = json.loads(kwargs.pop('input'))
            command = shlex.split(payload[0])
            command[-1] = command[-1].replace('/workspace', str(cwd)).replace(
                '/data/target', str(self.root / 'data/target')).replace("'/opt'", repr(str(Path(__file__).resolve().parents[3])))
            command[-1] = ("import os; open(" + repr(str(self.root / 'audit-pids'))
                + ",'a').write(str(os.getpid())+'\\n'); " + command[-1])
            payload[0] = shlex.join(command)
            wrapper = args[-1].replace('/campaign-control/finalized', str(self.root / 'control' / cwd.name / 'finalized'))
            return self.real_run([sys.executable, '-I', '-c', wrapper], input=json.dumps(payload), cwd=cwd,
                env={**os.environ, 'PATH': str(Path(sys.executable).parent) + os.pathsep + os.environ.get('PATH', '')}, **kwargs)
        if op == 'exec':
            # Intercept only Docker: retain the production CPU execution wrapper,
            # stdin/stdout pipes and output limits, without requiring a daemon.
            cwd = Path(args[3])
            finalized = self.root / 'control' / cwd.name / 'finalized'
            wrapper = args[-1].replace('/campaign-control/finalized', str(finalized))
            return self.real_run([sys.executable, '-c', wrapper], cwd=cwd,
                env={**os.environ, 'PATH': str(Path(sys.executable).parent) + os.pathsep + os.environ.get('PATH', '')},
                **kwargs)
        if op in ('create', 'run'):
            name = args[args.index('--name') + 1]
        with (self.root / 'docker-calls.jsonl').open('a') as log:
            log.write(json.dumps({'op': op, 'name': name, 'at': time.time()}) + '\n')
        fault = self.root / ('fault-' + op)
        mode = fault.read_text() if fault.exists() else ''
        if mode == 'pause':
            end = time.monotonic() + kwargs['timeout']
            while fault.exists() and time.monotonic() < end:
                time.sleep(.02)
            if fault.exists():
                raise subprocess.TimeoutExpired(args, kwargs['timeout'])
        if mode == 'timeout':
            # Real subprocess timeout at the intercepted transport boundary.
            self.real_run([sys.executable, '-c', 'import time; time.sleep(60)'],
                          timeout=kwargs['timeout'] if op == 'logs' else .2)
        if mode == 'error':
            return subprocess.CompletedProcess(args, 1, '', 'Docker daemon unavailable')
        output = ''
        if op == 'run':
            assert '--read-only' in args and any(str(a).endswith(':/workspace:ro') for a in args)
            assert args[-2:] == ['sleep', 'infinity'] and '-d' in args
            if name in self.containers:
                return subprocess.CompletedProcess(args, 1, '', 'Container name already in use')
            self.containers[name] = dict(kind='audit',
                cwd=args[args.index('--workdir') + 1], done=threading.Event(),
                state={'Running': True, 'Status': 'running'})
            self.persist(name)
        elif op == 'create':
            if name in self.containers:
                return subprocess.CompletedProcess(args, 1, '', 'Container name already in use')
            cwd = args[args.index('--workdir') + 1]
            def create():
                if name not in self.containers:
                    self.containers[name] = dict(command=args[-3], deadline=float(args[-2]), cwd=cwd,
                        cancelled=str(self.root / 'control' / Path(cwd).name / Path(args[-1]).name),
                        done=threading.Event(), state={'Running': False, 'Status': 'created'})
                    self.persist(name)
            if mode == 'delayed':
                threading.Timer(1, create).start()
                raise subprocess.TimeoutExpired(args, kwargs['timeout'])
            create()
        elif op == 'start':
            assert not any(c['state']['Running'] for c in self.containers.values()
                           if c.get('kind') != 'audit'), 'Overlapping GPU ownership'
            item = self.containers[name]
            def start():
                if name not in self.containers:
                    return  # A delayed request cannot revive a removed container.
                log = (self.root / 'cpu-logs' / name).open('w')
                fenced = Path(item['cancelled']).exists()
                command = 'exit 137' if fenced else 'exit 124' if time.time() >= item['deadline'] else item['command']
                process = subprocess.Popen(['bash', '-e', '-c', command], cwd=item['cwd'],
                    stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
                item.update(process=process, state={'Running': True, 'Status': 'running'})

                def finish():
                    try:
                        code = process.wait(timeout=max(.01, item['deadline'] - time.time()))
                    except subprocess.TimeoutExpired:
                        os.killpg(process.pid, signal.SIGKILL)
                        process.wait()
                        code = 124
                    log.close()
                    item['state'] = dict(Running=False, Status='exited', ExitCode=code,
                        FinishedAt=datetime.now(timezone.utc).isoformat(), Error='', OOMKilled=False)
                    self.persist(name)
                    item['done'].set()

                threading.Thread(target=finish, daemon=True).start()
            if mode in ('delayed', 'never'):
                if mode == 'delayed':
                    threading.Timer(1, start).start()
                raise subprocess.TimeoutExpired(args, kwargs['timeout'])
            start()
        elif name not in self.containers:
            return subprocess.CompletedProcess(args, 1, '', 'error: no such object: ' + name)
        elif op == 'inspect':
            if mode == 'stopped' and self.containers[name].get('kind') == 'audit':
                self.containers[name]['state'] = {'Running': False, 'Status': 'exited'}
                self.persist(name)
            output = json.dumps(self.containers[name]['state'])
        elif op == 'logs':
            assert kwargs['timeout'] <= 2, 'Log retrieval must stay bounded'
            output = (self.root / 'cpu-logs' / name).read_text()
        elif op in ('stop', 'rm'):
            self.stop(self.containers[name])
            if op == 'rm':
                del self.containers[name]
                (self.root / 'cpu-containers' / (name + '.json')).unlink(missing_ok=True)
        else:
            raise AssertionError('Unexpected Docker operation: ' + op)
        if mode == 'after':
            raise subprocess.TimeoutExpired(args, kwargs['timeout'])
        return subprocess.CompletedProcess(args, 0, output, '')


def serve(root):
    sandbox.ROOT = root
    sandbox.DATA = root / 'data'
    sandbox.SETTINGS = {'token': 'offline-control'}
    sandbox.initialize_state()
    transport = CpuDocker(root)
    subprocess.run = transport.run
    sandbox.common_args = lambda thread, name, gpu=False, readonly=False: [
        '--name', name, '--workdir', str(sandbox.workspace(thread)),
        *(['--read-only', '-v', str(sandbox.workspace(thread)) + ':/workspace:ro'] if readonly else [])]
    sandbox.ensure_cpu = lambda thread: str(sandbox.workspace(thread))
    def fatal(args):
        print('Offline service thread failed:', args.exc_value, flush=True)
        os._exit(1)
    threading.excepthook = fatal
    threading.Thread(target=sandbox.worker, daemon=True).start()
    threading.Thread(target=sandbox.deadlines, daemon=True).start()
    # HTTPServer resolves a display name while binding. Offline controls must
    # not wait on the host's reverse-DNS resolver even for 127.0.0.1.
    socket.getfqdn = lambda address: address
    server = sandbox.ThreadingHTTPServer(('127.0.0.1', 0), sandbox.Handler)
    server.timeout = .1
    (root / 'port').write_text(str(server.server_port))
    try:
        while not (root / 'stop').exists():
            server.handle_request()
    finally:
        for item in list(transport.containers.values()):
            transport.stop(item)
        server.server_close()


def eventually(function, seconds=8):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        value = function()
        if value:
            return value
        time.sleep(.05)
    raise AssertionError('Offline control did not reach expected state')


if __name__ == '__main__':
    serve(Path(sys.argv[1]))
