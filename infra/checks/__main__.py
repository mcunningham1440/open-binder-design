"""Run explicit offline acceptance groups; live and prepared-environment checks are separate."""
import argparse
import json
import os
import signal
import subprocess
import sys
import time

from infra.inputs.config import ROOT

GROUPS = {
    'package': [('offline.package',)],
    'controller': [('offline.controller_models',), ('offline.recovery',),
                   ('diagnostics.caching', '--model', 'us.moonshotai.kimi-k3'),
                   ('diagnostics.caching', '--model', 'us.moonshotai.kimi-k3.1'),
                   ('diagnostics.caching', '--model', 'us.zai.glm-5.3')],
    'sandbox': [('offline.job_status',), ('offline.job_launch',)],
    'lifecycle': [('offline.acquisition',), ('offline.lifecycle',), ('offline.readiness',)],
    'image': [('offline.image',), ('offline.retention',)],
    'evaluation': [('offline.evaluation',)],
    'slow': [('offline.job_status', '--slow')],
}
BOOTSTRAP = '''import runpy, socket, sys
connect, connect_ex, resolve = socket.socket.connect, socket.socket.connect_ex, socket.getaddrinfo
def local(address):
    if address[0] not in ('127.0.0.1', '::1', 'localhost'):
        raise AssertionError('Offline checks permit only loopback connections')
def guarded_connect(self, address, method=connect):
    local(address)
    return method(self, address)
def guarded_resolve(host, *args, **kwargs):
    local((host,))
    return resolve(host, *args, **kwargs)
socket.socket.connect = guarded_connect
socket.socket.connect_ex = lambda self, address: guarded_connect(self, address, connect_ex)
socket.getaddrinfo = guarded_resolve
sys.argv = sys.argv[1:]
runpy.run_module(sys.argv[0], run_name='__main__')
'''


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('group', nargs='?', default='offline', choices=['offline', *GROUPS])
    args = parser.parse_args()
    commands = GROUPS[args.group] if args.group != 'offline' else [c for g, cs in GROUPS.items() if g != 'slow' for c in cs]
    folder = ROOT / '.open-binder-design/checks' / (time.strftime('%Y%m%d-%H%M%S') + '-' + str(os.getpid()))
    folder.mkdir(parents=True)
    results = []
    for index, command in enumerate(commands):
        module, *options = command
        log = folder / f'{index:02d}-{module}.log'
        started = time.monotonic()
        with log.open('w') as stream:
            process = subprocess.Popen([sys.executable, '-c', BOOTSTRAP, 'infra.checks.' + module, *options],
                cwd=ROOT, stdout=stream, stderr=subprocess.STDOUT, start_new_session=True,
                env={**os.environ, 'PYTHONPATH': str(ROOT), 'LANGSMITH_TRACING': 'false',
                     'LANGCHAIN_TRACING_V2': 'false', 'AWS_EC2_METADATA_DISABLED': 'true'})
            try:
                code = process.wait(timeout=900)
            except subprocess.TimeoutExpired:
                code = 124
            finally:
                # Also reap service children after a failed/interrupted scenario.
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                process.wait()
        results.append(dict(command=list(command), exit_code=code, seconds=round(time.monotonic() - started, 2), log=str(log)))
        (folder / 'results.json').write_text(json.dumps(results, indent=2) + '\n')
        print(f'{"PASS" if code == 0 else "FAIL"} {" ".join(command)} ({results[-1]["seconds"]}s)', flush=True)
    print('Offline evidence:', folder)
    raise SystemExit(any(r['exit_code'] for r in results))
