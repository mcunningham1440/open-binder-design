"""One unattended campaign, with bounded retries and one persistent wall-clock budget."""
import argparse
import fcntl
import hashlib
import json
from pathlib import Path
import re
import time
import urllib.error

from botocore.exceptions import (ClientError, ConnectionClosedError, ConnectTimeoutError,
                                 EndpointConnectionError, ReadTimeoutError)

from langgraph.errors import GraphRecursionError
from agent.controller import run, STATE_DIR, CampaignDeadlineExceeded, CampaignEnded, DEFAULT_LAUNCH_MESSAGE
from agent.sandbox import configured_sandbox, validate_campaign_end

CONTINUE = ('The campaign budget has not expired. Continue the original task if useful work remains. '
            'Inspect saved files and job state; do not duplicate completed computations. '
            'Keep /workspace/outputs/binders.csv and /workspace/outputs/report.md current. '
            'If no further work would improve the result, explain why and finish.')
FULL_CONTINUE = ('The original design deadline has not elapsed. Continue the original task against that same '
                 'deadline: inspect saved results and jobs, improve and validate the candidate set, and keep '
                 '/workspace/outputs/binders.csv and /workspace/outputs/report.md current. Do not repeat '
                 'completed computations. During the final 60 minutes, you may use end_campaign if no further '
                 'productive work fits; otherwise continue until the original deadline. A final chat response '
                 'does not terminate the campaign.')


def save(path, state):
    temp=path.with_suffix('.tmp');temp.write_text(json.dumps(state,indent=2)+'\n');temp.replace(path)


def transient(exc):
    if isinstance(exc, ClientError):
        error = exc.response.get('Error', {}).get('Code', '')
        return error in {'ThrottlingException', 'TooManyRequestsException',
                         'ServiceUnavailableException', 'InternalServerException',
                         'ModelNotReadyException', 'ModelTimeoutException'} or (
            exc.response.get('ResponseMetadata', {}).get('HTTPStatusCode') in (429, 500, 502, 503, 504))
    if isinstance(exc, (ConnectionClosedError, ConnectTimeoutError, EndpointConnectionError, ReadTimeoutError)):
        return True
    return isinstance(exc, (urllib.error.URLError, ConnectionError, TimeoutError))


def supervise(config_path):
    config=json.loads(Path(config_path).read_text())
    thread=config['thread']
    if not re.fullmatch(r'[A-Za-z0-9_-]{1,64}',thread):raise ValueError('Invalid thread')
    prompt=config.get('prompt',DEFAULT_LAUNCH_MESSAGE);budget=float(config.get('budget_seconds',86400))
    max_steps=config.get('max_steps')
    if max_steps is not None:max_steps=int(max_steps)
    continuations=int(config.get('continuations',4))
    full_budget = config.get('require_full_budget', True)
    if type(full_budget) is not bool:raise ValueError('Invalid full-budget policy')
    max_retries=int(config.get('max_retries',5))
    if not prompt or not 0<=continuations<=100 or not 0<=max_retries<=20:raise ValueError('Invalid supervisor config')
    root=STATE_DIR/'supervisors'/thread;root.mkdir(parents=True,exist_ok=True)
    path=root/'status.json'
    digest=hashlib.sha256(json.dumps(config,sort_keys=True).encode()).hexdigest()
    with (root/'lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        state=json.loads(path.read_text()) if path.exists() else dict(config_sha256=digest,thread=thread,
            continuation=0,chunks=0,retries=0,invocations=0,status='running',events=[])
        if state['config_sha256']!=digest:raise ValueError('Campaign config is immutable; use a new thread')
        if state['status'] in ('completed','expired','failed'):
            finish(thread,state,path)
            return state
        while True:
            state['status']='running';state['invocations']+=1
            save(path,state)
            index=state['continuation']
            try:
                response=run(prompt if index==0 else (FULL_CONTINUE if full_budget else CONTINUE),thread,max_steps,budget,
                    input_id=f'supervisor-{thread}-{index}', prompt_sections=config.get('prompt_sections'),
                    num_designs=config.get('num_designs'))
                (root/'last-response.txt').write_text(response+'\n')
                state['retries']=0
                if not full_budget and index>=continuations:
                    state['status']='completed'
                else:
                    state['continuation']+=1
                    state['events'].append({'time':time.time(),'kind':'early_completion','continuation':index})
            except GraphRecursionError:
                state['chunks']+=1
                state['events'].append({'time':time.time(),'kind':'step_limit_resume'})
            except CampaignEnded as exc:
                state['status']='completed'
                state['campaign_end']=exc.receipt
                state['events'].append({'time':time.time(),'kind':'agent_termination','receipt':exc.receipt})
            except CampaignDeadlineExceeded:
                state['status']='expired'
            except Exception as exc:
                state['retries']+=1
                retry=transient(exc) and state['retries']<=max_retries
                state['events'].append({'time':time.time(),'kind':'retry' if retry else 'failed',
                    'exception':type(exc).__name__,'detail':str(exc)[-1500:]})
                if not retry:state['status']='failed'
                else:
                    save(path,state)
                    # Downtime counts against the same persisted timer.
                    timer=json.loads((STATE_DIR/'timers'/(thread+'.json')).read_text())
                    remaining=timer['started_at']+timer['budget_seconds']-time.time()
                    time.sleep(max(0,min(60,2**state['retries'],remaining)))
            state['updated_at']=time.time();save(path,state)
            print(json.dumps({k:v for k,v in state.items() if k!='events'}),flush=True)
            if state['status'] in ('completed','expired','failed'):
                finish(thread,state,path)
                return state


def finish(thread,state,path):
    if state.get('archive'):return
    backend=configured_sandbox(STATE_DIR,thread)
    # Retry only the idempotent finalization operation, never arbitrary agent code.
    for attempt in range(3):
        try:
            archive=backend.call('finalize', archive_scope='submission')
            receipt=archive.get('campaign_end')
            if receipt:
                timer=json.loads((STATE_DIR/'timers'/(thread+'.json')).read_text())
                validate_campaign_end(receipt,thread,timer['started_at'],timer['budget_seconds'])
                if state.get('campaign_end') and state['campaign_end']!=receipt:
                    raise ValueError('Campaign-end receipt differs from its frozen archive')
                if not state.get('campaign_end'):
                    state['events'].append({'time':time.time(),'kind':'agent_termination','receipt':receipt})
                state['campaign_end']=receipt
                state['status']='completed'
            state['archive']=archive
            state.pop('archive_error',None);save(path,state);return
        except Exception as exc:
            state['archive_error']=str(exc)[-1500:];save(path,state)
            if attempt<2:time.sleep(5)
    raise RuntimeError('Final archive failed; workspace retained and periodic backups remain enabled')


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('config');a=p.parse_args()
    result=supervise(a.config)
    # Terminal failures remain visible in status, but must not trigger an unbounded
    # systemd retry loop on deterministic inputs. Service failures are process crashes.
    print('Campaign terminal state:',result['status'],flush=True)


if __name__=='__main__':main()
