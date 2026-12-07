"""AWS-owned polling of the canonical run.py; one controller-local lock per deployment."""
import fcntl
import json
from pathlib import Path
import subprocess
import sys
import time

from infra.inputs.config import load_plan, deployment_dir


def adopt_records(records):
    """Install once, preserving newer state and the receipt of any completed predecessor."""
    from infra.aws.bundle import fingerprint
    import boto3
    state=records['shakeout.json']
    if fingerprint(state['plan'])!=state['plan_sha256']:
        raise ValueError('Controller source is not the frozen source')
    folder=deployment_dir(state['plan'], Path('.'))
    folder.mkdir(parents=True,exist_ok=True)
    with (folder/'shakeout.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        target=folder/'shakeout.json'
        old=json.loads(target.read_text()) if target.exists() else {}
        previous=old.get('lifecycle')
        if previous and previous['id']!=state['lifecycle']['id']:
            with boto3.client('s3',region_name=old['plan']['region']).get_object(
                    Bucket=previous['bucket'],Key=previous['receipt_key'])['Body'] as body:
                receipt=json.loads(body.read())
            recovery=state.get('readiness_recovery', {})
            retained=(recovery.get('previous')==previous and receipt['phase']=='failed'
                and receipt.get('finish_mode')=='retain' and receipt.get('recovery_disks_retained')
                and receipt['plan']==state['plan'] and old['plan']==state['plan']
                and receipt['plan_sha256']==recovery.get('previous_fingerprint')
                and old['plan_sha256']==receipt['plan_sha256']
                and recovery.get('controller_archive', {}).get('verified')
                and recovery.get('workspace_archive', {}).get('verified')
                and not (Path('.open-binder-design/timers')/(state['plan']['thread']+'.json')).exists()
                and not (Path('.open-binder-design/supervisors')/state['plan']['thread']).exists())
            if (receipt['lifecycle']['id']!=previous['id'] or not receipt.get('controller_stopped')
                    or not (retained or (receipt['phase']=='finished' and receipt.get('cleanup_verified')))):
                raise ValueError('Previous hosted run still needs recovery; preserve its records')
            if retained:
                if recovery.get('evaluation_staging'):
                    from infra.runtime.evaluation.worker import staging_recovery_state
                    failure = recovery['staging_failure']
                    if (failure != receipt.get('evaluation_staging_failure')
                            or any(state.get(k) != receipt.get(k) or state.get(k) != old.get(k)
                                   for k in ('evaluation_entries', 'evaluation_inputs_archive', 'evaluation_stop_at'))
                            or staging_recovery_state(Path('.open-binder-design'), state, failure) != recovery['evaluation_state']):
                        raise ValueError('Retained evaluation requests, deadline or attempt state changed during recovery')
                if old.get('tracing_project') != state.get('tracing_project'):
                    raise ValueError('Readiness recovery must retain the campaign tracing project')
                prior=json.loads((folder/'campaign.json').read_text())
                if any(prior.get(k)!=records['campaign.json'].get(k) for k in ('deadline','outputs','gpu_source','capacity_block')):
                    raise ValueError('Readiness recovery must retain the existing infrastructure and deadline')
            prefix = 'staging-failed-' if retained and recovery.get('evaluation_staging') else 'readiness-failed-'
            history=folder/'history'/((prefix if retained else 'completed-')+previous['id'])
            history.mkdir(parents=True,exist_ok=True)
            for name in records:
                source=folder/name
                if source.exists():
                    saved=history/name
                    if saved.exists() and saved.read_bytes()!=source.read_bytes():
                        raise ValueError('Previous hosted history changed')
                    saved.write_bytes(source.read_bytes())
            (history/'receipt.json').write_text(json.dumps(receipt,indent=2)+'\n')
            old={}; previous=None
        if previous:
            if (old['plan_sha256']!=state['plan_sha256'] or old['plan']!=state['plan']
                    or old.get('tracing_project')!=state.get('tracing_project')):
                raise ValueError('Hosted source or frozen plan changed')
            return  # Never roll back hosted phase, timers or command IDs on recovery.
        if old and (old['plan_sha256']!=state['plan_sha256'] or old['plan']!=state['plan']
                    or old.get('tracing_project')!=state.get('tracing_project')):
            raise ValueError('Another frozen run exists on the controller')
        state['lifecycle']['handoff']='active'
        for name,data in records.items():
            target=folder/name
            temp=target.with_suffix('.tmp')
            temp.write_text(json.dumps(data,indent=2)+'\n'); temp.replace(target)


def main():
    plan = load_plan()
    path = deployment_dir(plan, Path('.')) / 'shakeout.json'
    while True:
        state = json.loads(path.read_text())
        if state['phase'] in ('finished', 'failed') and not state.get('stop_pending'):
            return
        if state['phase'] == 'finalizing':
            # The independent finalizer exclusively owns its receipt, including self-stop.
            print('Independent AWS finalization owns cleanup', flush=True)
        else:
            subprocess.run([sys.executable, 'infra/run.py', 'advance', '--hosted'], check=False)
        time.sleep(30)


if __name__ == '__main__':
    main()
