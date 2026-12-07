"""Live fault checks on the GPU host: paused supervisor and paused Docker daemon.

Run only outside agent campaigns. Uses real containers and the deployed HTTPS API.
Every paused process is resumed in finally; evidence is saved beside model checks.
"""
import json
import os
from pathlib import Path
import signal
import ssl
import subprocess
import threading
import time
import urllib.request
from uuid import uuid4

ROOT=Path('/opt/open-binder-design-models/campaigns')
settings=json.loads(Path('/opt/open-binder-design/sandbox.json').read_text())
tls=ssl.create_default_context(cafile='/opt/open-binder-design/server.crt')
endpoint='https://'+settings['private_ip']+':8443'


def call(thread, operation, **params):
    request=urllib.request.Request(endpoint+'/'+operation,
        data=json.dumps(dict(thread_id=thread,**params)).encode(),
        headers={'Authorization':'Bearer '+settings['token'],'Content-Type':'application/json'})
    with urllib.request.urlopen(request,context=tls,timeout=100) as response:return json.load(response)


def pid(unit):
    return int(subprocess.check_output(['systemctl','show','-p','MainPID','--value',unit],text=True))


def wait_file(path, seconds=30):
    end=time.time()+seconds
    while not path.exists():
        if time.time()>end:raise TimeoutError(str(path))
        time.sleep(.2)


def wait_job(thread, job):
    for _ in range(60):
        try:
            result=call(thread,'status',job_id=job['id'])
            if result['state'] not in ('queued','running','cancelling'):return result
        except (OSError,ValueError):pass
        time.sleep(1)
    raise TimeoutError(job['id'])


def supervisor_pause():
    thread='paused-supervisor-'+uuid4().hex[:8]
    call(thread,'register',started_at=time.time(),budget_seconds=25)
    call(thread,'execute',command='echo ready',timeout=5)
    job=call(thread,'submit',job_name='deadline',environment='esmfold2',
        command='touch /workspace/gpu-started; sleep 45; touch /workspace/late-gpu',timeout_seconds=60)
    result={};errors=[]
    def execute():
        try:result.update(call(thread,'execute',command='touch /workspace/cpu-started; sleep 45; touch /workspace/late-cpu',timeout=60))
        except Exception as exc:errors.append(str(exc))
    worker=threading.Thread(target=execute);worker.start()
    work=ROOT/'workspaces'/thread
    wait_file(work/'gpu-started');wait_file(work/'cpu-started')
    process=pid('open-binder-design-sandbox');assert process>1
    os.kill(process,signal.SIGSTOP)
    try:
        time.sleep(28)
        state=json.loads(subprocess.check_output(['docker','inspect','--format','{{json .State}}','obd-job-'+job['id']],text=True,timeout=15))
        assert not state['Running'] and state['ExitCode']==124,state
        assert not (work/'late-cpu').exists() and not (work/'late-gpu').exists()
    finally:os.kill(process,signal.SIGCONT)
    worker.join(timeout=30);assert not worker.is_alive() and not errors,errors
    assert result['exit_code']==124,result
    status=wait_job(thread,job);assert status['state']=='timed_out',status
    return dict(thread=thread,gpu_state=state,cpu_result=result,job=status,archive=call(thread,'finalize'))


def docker_pause():
    thread='paused-docker-'+uuid4().hex[:8]
    call(thread,'register',started_at=time.time(),budget_seconds=180)
    job=call(thread,'submit',job_name='one-effect',environment='esmfold2',
        command='echo once >> /workspace/effects; touch /workspace/started; sleep 3; touch /workspace/finished',timeout_seconds=20)
    work=ROOT/'workspaces'/thread;wait_file(work/'started')
    process=pid('docker');assert process>1
    os.kill(process,signal.SIGSTOP)
    try:
        wait_file(work/'finished',seconds=10)
        # Cross the 45-second Docker client timeout and the job's deadline.
        # The completed container must retain its true completion timestamp.
        time.sleep(50)
    finally:os.kill(process,signal.SIGCONT)
    status=wait_job(thread,job)
    assert status['state']=='succeeded',status
    assert (work/'effects').read_text()=='once\n'
    return dict(thread=thread,job=status,effect_count=1,archive=call(thread,'finalize'))


if __name__=='__main__':
    import sqlite3
    with sqlite3.connect(ROOT/'state.sqlite') as db:
        active=db.execute('SELECT thread FROM campaigns WHERE deadline>? AND thread NOT IN (SELECT thread FROM finals)',(time.time(),)).fetchall()
    if active:raise ValueError('Finalize other campaigns before fault checks')
    evidence=dict(supervisor_pause=supervisor_pause(),docker_pause=docker_pause(),passed=True,checked_at=time.time())
    path=Path('/opt/open-binder-design-models/suite/reliability-checks.json');path.write_text(json.dumps(evidence,indent=2)+'\n')
    print('Paused-supervisor deadlines and Docker-timeout recovery passed:',path)
