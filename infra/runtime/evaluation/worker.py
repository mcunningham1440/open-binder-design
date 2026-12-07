"""Trusted evaluation queue on one acquired GPU, independent of design controllers."""
import base64
import fcntl
import json
import os
import re
import shlex
import time

import boto3
from langsmith import Client, trace, tracing_context

from agent.controller import STATE_DIR, ThreadTiming
from agent.sandbox import configured_sandbox
from agent.supervisor import save
from infra.runtime.evaluation import request as requests
from infra.runtime.evaluation.transfer import execute
from infra.inputs.config import ROOT, deployment_dir, load_plan


class StagingCommandFailed(RuntimeError):
    """A submitted staging command ended unsuccessfully."""


def evaluation_attempt(owner, request):
    return 'eval-' + requests.sha(requests.encoded([owner, request]))[:24]


def staging_recovery_state(root, run, failure):
    """Accept only the recorded, untimed staging failure and intact prior results."""
    entries = {e['request']['id']: requests.validate(e['request']) for e in run['evaluation_entries']}
    journal = json.loads((root / 'evaluation-queues' / run['plan']['thread'] / 'status.json').read_text())
    results = journal['results']
    pending = [ident for ident in entries if ident not in results]
    if (journal['status'] != 'running' or journal.get('staging_failure') != failure
            or not pending or set(results) != set(list(entries)[:len(results)])
            or pending[0] != failure['request_id']):
        raise ValueError('Retained queue does not match the recorded staging failure')
    attempt = evaluation_attempt(failure['lifecycle_id'], pending[0])
    if journal.get('commands', {}).get(attempt + '-stage', {}).get('id') != failure['command_id']:
        raise ValueError('Retained staging command does not match the receipt')

    attempts = root / 'evaluations'
    for ident in pending:
        if (attempts / evaluation_attempt(failure['lifecycle_id'], ident) / 'status.json').exists():
            raise ValueError('A pending evaluation already has a saved clock or attempt')
    completed = {}
    for ident, result in results.items():
        attempt = result.get('attempt', '')
        if not re.fullmatch(r'eval-[a-f0-9]{24}', attempt):
            raise ValueError('Invalid completed evaluation attempt identity')
        path = attempts / attempt / 'status.json'
        if not path.is_file():
            raise ValueError('Completed queue result has no retained attempt')
        state = json.loads(path.read_text())
        request = entries[ident]
        if (result['status'] != 'completed' or state.get('request_id') != ident
                or state.get('result') != result or not state.get('stopped_at')
                or state.get('policy') != request['policy'] or state.get('seeds') != request['seeds']
                or not (result.get('scores') or {}).get('predictions_complete') or not state.get('designs')
                or set(state.get('jobs', {})) != {f'{d}-{m}-{seed}' for d in state['designs']
                    for m in request['policy']['models'] for seed in request['seeds']}
                or any(j.get('state') != 'succeeded' for j in state['jobs'].values())):
            raise ValueError('A prior evaluation is incomplete or changed')
        completed[ident] = requests.sha(requests.encoded(state))
    return {'completed': completed, 'pending': pending}


def freeze(state, plan, s3, bucket):
    """Save seeds/request locally before publishing; a retry never draws new seeds."""
    path = STATE_DIR / 'evaluation-requests' / (plan['thread'] + '.json')
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        request = requests.validate(json.loads(path.read_text()))
        if request['submission'] != state['design_result']['archive']:
            raise ValueError('Frozen submission changed')
    else:
        from infra.aws.bundle import source_archive
        source = requests.put(s3, bucket, 'jobs/evaluation-source', source_archive(plan))
        request = requests.create(s3, bucket, plan, state['design_result']['archive'], ROOT,
            runtime={k: state['native_context'][k] for k in ('images', 'weights_sha256')},
            provenance={'source_fingerprint': state['plan_sha256'], 'tracing_project': state.get('tracing_project'),
                        'source_archive': source,
                        'design_result': {k: state['design_result'].get(k) for k in ('status', 'campaign_end')}})
        save(path, request)
    ref = requests.put(s3, bucket, 'jobs/evaluation-requests', requests.encoded(request))
    return ref, request


def remote(run, journal, path, name, operation, value):
    """SSM responses carry a small content-addressed reference, never large unit maps."""
    from infra.aws import campaign
    from infra.run import remote_status
    commands = journal.setdefault('commands', {})
    if operation == 'stage':
        # A 450-unit continuation manifest exceeds SSM's inline command limits.
        ref = requests.put(campaign.infra.aws('s3'), run['lifecycle']['bucket'],
                           'jobs/evaluation-stage-settings', base64.b64decode(value))
        value = base64.b64encode(requests.encoded({'settings_ref': ref})).decode()
    result_key = run['lifecycle']['prefix'] + '/evaluation-commands/' + requests.sha(name.encode())
    if name not in commands:
        commands[name] = {'requested': True}
        save(path, journal)
        command = ('cd /opt/open-binder-design/project\n/opt/open-binder-design/service-venv/bin/python '
            '-m infra.runtime.evaluation.transfer ' + shlex.join([operation, value, '--result-key', result_key]))
        commands[name]['id'] = campaign.send(run['lifecycle']['worker'], command, 3600)
        save(path, journal)
    if 'id' not in commands[name]:
        raise ValueError('Uncertain evaluation staging/checkpoint command; inspect before retrying')
    try:
        campaign.await_command(run['lifecycle']['worker'], commands[name]['id'])
    except RuntimeError as exc:
        if operation == 'stage':
            raise StagingCommandFailed(str(exc)) from exc
        raise
    ref = json.loads(remote_status(run['lifecycle']['worker'], commands[name]['id']).strip().splitlines()[-1])
    return json.loads(requests.read(campaign.infra.aws('s3'), ref))


def elapsed(state, now=None):
    return state.get('previous_spent_seconds', 0) + max(0, (time.time() if now is None else now) - state['started_at'])


def remaining(request, checkpoint, additional_seconds_per_design):
    previous = checkpoint or {}
    allocated = previous.get('allocated_seconds', request['policy']['evaluation_budget_seconds'])
    allocated += additional_seconds_per_design * request['policy']['num_designs']
    return allocated, max(0, allocated - previous.get('spent_seconds', 0))


def run_entry(run, entry, journal, journal_path, s3, stop_requested):
    from infra.runtime.evaluation.batches import run as run_batches
    from infra.runtime.readiness import digest
    from infra.checks.readiness.native_evaluation import main as native_check
    request = requests.validate(entry['request'])
    previous = entry.get('checkpoint')
    def pending():
        allocated, _ = remaining(request, previous, entry.get('additional_seconds_per_design', 0))
        checkpoint = dict(previous or {}, request_id=request['id'], campaign=request['campaign'], quiesced=True,
            prepared=(previous or {}).get('prepared', bool(previous)), units=(previous or {}).get('units', {}),
            allocated_seconds=allocated, spent_seconds=(previous or {}).get('spent_seconds', 0))
        original = (previous or {}).get('archive', request['submission'])
        checkpoint['archive'] = entry.get('artifacts', {}).get(original['sha256'], original)
        ref = requests.put(s3, run['lifecycle']['bucket'], 'jobs/evaluation-checkpoint-records', requests.encoded(checkpoint))
        return {'status': 'pending', 'request_id': request['id'], 'campaign': request['campaign'], 'checkpoint': ref,
                'reason': 'Insufficient attempt time or operator pause'}
    thread = evaluation_attempt(run['lifecycle']['id'], request['id'])
    root = STATE_DIR / 'evaluations' / thread
    path = root / 'status.json'
    root.mkdir(parents=True, exist_ok=True)
    state = json.loads(path.read_text()) if path.exists() else None
    if state and (state.get('request_id') != request['id'] or state.get('policy') != request['policy']
                  or state.get('seeds') != request['seeds']):
        raise ValueError('Saved evaluation request, policy or seeds changed')
    if state and state.get('result'):
        return state['result']
    if not state and (stop_requested() or run['evaluation_stop_at'] - time.time() <= 600
                      or remaining(request, previous, entry.get('additional_seconds_per_design', 0))[1] <= 600):
        return pending()
    staging = {'request': request, 'artifacts': entry.get('artifacts', {}), 'checkpoint': previous, 'thread': thread}
    name = thread + '-stage'
    try:
        staged = remote(run, journal, journal_path, name, 'stage',
                        base64.b64encode(requests.encoded(staging)).decode())
    except StagingCommandFailed:
        if state is None and run['plan'].get('evaluation_queue'):
            journal['staging_failure'] = {'lifecycle_id': run['lifecycle']['id'],
                                          'request_id': request['id'],
                                          'command_id': journal['commands'][name]['id']}
            save(journal_path, journal)
        raise
    if journal.pop('staging_failure', None) is not None:
        save(journal_path, journal)
    # Each target/policy/hardware context is checked with labelled controls.
    # No scientific timer exists until the gate and restoration have succeeded.
    if not state:
        probe = 'eval-ready-' + digest(staged['native_context'])[:32]
        probe_settings = {**staging, 'thread': probe, 'checkpoint': None}
        evidence = STATE_DIR / (probe + '.json')
        original_context = {k: v for k, v in staged['native_context'].items() if k not in ('evaluation_inputs', 'policy')}
        same_acquisition = (bool(run.get('design_result')) and original_context == run.get('native_context')
                            and not run['plan'].get('evaluation_queue'))
        if not same_acquisition:
            if not evidence.exists() or not json.loads(evidence.read_text()).get('passed'):
                remote(run, journal, journal_path, probe + '-stage', 'stage',
                       base64.b64encode(requests.encoded(probe_settings)).decode())
            native_check(probe, digest(staged['native_context']), request=request,
                         budget_seconds=min(5400, max(1, int(run['evaluation_stop_at'] - time.time() - 600))))
        allocated, available = remaining(request, previous, entry.get('additional_seconds_per_design', 0))
        now = time.time()
        hard_stop = run['evaluation_stop_at']
        budget = min(available, hard_stop - now)
        if budget <= 600 or stop_requested():
            return pending()
        state = dict(request_id=request['id'], campaign=request['campaign'], started_at=now,
            budget_seconds=budget, allocated_seconds=allocated,
            previous_spent_seconds=(previous or {}).get('spent_seconds', 0), policy=request['policy'],
            seeds=request['seeds'], execution_mode='design_batches_v1', jobs={},
            failure_counts=dict((previous or {}).get('failure_counts', {})), hardware=staged['hardware'])
        state['jobs'] = {key: {'state': 'succeeded', 'provenance': unit.get('provenance')}
                         for key, unit in (previous or {}).get('units', {}).items()}
        save(path, state)
    backend = configured_sandbox(STATE_DIR, thread)
    backend.register(ThreadTiming(started_at=state['started_at'], budget_seconds=state['budget_seconds']))
    deadline = state['started_at'] + state['budget_seconds']
    if not state.get('prepared') and (time.time() >= deadline or stop_requested()):
        archive = backend.call('finalize')
        stopped = time.time()
        checkpoint = dict(request_id=request['id'], campaign=request['campaign'], attempt=thread,
            archive=archive, quiesced=True, prepared=bool(previous and previous.get('prepared', True)),
            units=(previous or {}).get('units', {}), allocated_seconds=state['allocated_seconds'],
            spent_seconds=elapsed(state, stopped), failure_counts=state.get('failure_counts', {}), hardware=staged['hardware'])
        ref = requests.put(s3, run['lifecycle']['bucket'], 'jobs/evaluation-checkpoint-records', requests.encoded(checkpoint))
        state['result'] = dict(status='incomplete', request_id=request['id'], campaign=request['campaign'],
            checkpoint=ref, archive=archive, attempt=thread, scores=None)
        save(path, state)
        return state['result']

    def checkpoint(name):
        result = remote(run, journal, journal_path, thread + '-checkpoint-' + name, 'snapshot', thread)
        prior_units = (previous or {}).get('units', {})
        for key, unit in result['units'].items():
            unit['provenance'] = prior_units.get(key, {}).get('provenance') or {
                'attempt': thread, 'hardware': staged['hardware']}
        result.update(request_id=request['id'], campaign=request['campaign'], attempt=thread,
            allocated_seconds=state['allocated_seconds'], spent_seconds=elapsed(state, state.get('stopped_at')),
            failure_counts=state.get('failure_counts', {}), hardware=staged['hardware'])
        ref = requests.put(s3, run['lifecycle']['bucket'], 'jobs/evaluation-checkpoint-records', requests.encoded(result))
        state['checkpoint'] = ref
        save(path, state)
        return ref

    if not state.get('prepared'):
        execute(backend, 'python -m evaluation.grade prepare /workspace/submission /workspace/evaluation '
            '/workspace/evaluation-policy.json /data/target/scoring_construct.fasta /data/target/msa/scoring_construct.a3m')
        prepared = json.loads(execute(backend, 'cat /workspace/evaluation/submission.json'))
        if prepared['policy'] != {**request['policy'], 'seeds': request['seeds']}:
            raise ValueError('Prepared policy differs from frozen evaluation request')
        state['designs'] = [d['id'] for d in prepared['designs'] if d['valid']]
        state['prepared'] = True
        save(path, state)
    if not state.get('execution_finished'):
        if time.time() < deadline - 300:
            run_batches(backend, state, path, deadline, stop_requested, checkpoint)
        else:
            state['paused'] = True
        state['execution_finished'] = True
        save(path, state)
    if not state.get('archive') and not state.get('scores') and time.time() < deadline:
        graded = backend.execute('python -m evaluation.grade grade /workspace/evaluation', timeout=max(1, min(1800, int(deadline-time.time()))))
        if graded.exit_code not in (0, 2, 124):
            raise RuntimeError(graded.output[-3000:])
        if graded.exit_code in (0, 2):
            state['scores'] = json.loads(execute(backend, 'cat /workspace/evaluation/scores.json'))
            save(path, state)
    # Finalization fences execution even after timer expiry; no deadline extension.
    if not state.get('archive'):
        state['archive'] = backend.call('finalize')
        state['stopped_at'] = time.time()
        save(path, state)
    ref = checkpoint('final')
    complete = state.get('scores', {}).get('predictions_complete', False)
    state['result'] = dict(status='completed' if complete else 'incomplete', request_id=request['id'],
        campaign=request['campaign'], checkpoint=ref, archive=state['archive'], scores=state.get('scores'),
        attempt=thread, allocated_seconds=state['allocated_seconds'], spent_seconds=elapsed(state, state['stopped_at']))
    save(path, state)
    return state['result']


def main():
    from infra.aws import campaign
    from agent.tracing import activate_project
    plan = load_plan()
    run = json.loads((deployment_dir(plan) / 'shakeout.json').read_text())
    if run['phase'] != 'evaluation':
        return  # A retained controller can reboot before its old unit is disabled.
    base = json.loads((STATE_DIR / 'aws.json').read_text())
    secret = boto3.client('secretsmanager', region_name=base['Region']).get_secret_value(SecretId=base['ControllerSecretArn'])
    os.environ.update(json.loads(secret['SecretString']))
    activate_project(base)
    os.environ.update(LANGSMITH_TRACING='true', LANGSMITH_TRACING_SAMPLING_RATE='1.0')
    campaign.base, campaign.state = campaign.initialize(plan['region'], plan=plan)
    path = STATE_DIR / 'evaluation-queues' / plan['thread'] / 'status.json'
    path.parent.mkdir(parents=True, exist_ok=True)
    s3 = campaign.infra.aws('s3')
    def stop_requested():
        with s3.get_object(Bucket=base['Bucket'], Key=run['lifecycle']['prefix'] + '/evaluation-pause.json')['Body'] as body:
            return bool(json.loads(body.read())['requested'])
    client = Client(tracing_sampling_rate=1.0)
    try:
        with path.with_suffix('.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            journal = json.loads(path.read_text()) if path.exists() else {'results': {}, 'status': 'running'}
            if journal['status'] == 'finished':
                return
            for entry in run['evaluation_entries']:
                request = entry['request']
                if request['id'] in journal['results']:
                    continue
                project = request.get('provenance', {}).get('tracing_project') or {}
                with tracing_context(enabled=True, client=client,
                        project_name=project.get('name') or os.environ.get('LANGSMITH_PROJECT', 'open-binder-design'),
                        metadata={'thread_id': request['campaign'], 'campaign_id': request['campaign'],
                                  'phase': 'evaluation', 'trace_kind': 'evaluation'}), trace('evaluation.final',
                            run_type='chain', inputs={'request_id': request['id']}):
                    result = run_entry(run, entry, journal, path, s3, stop_requested)
                journal['results'][request['id']] = result
                save(path, journal)
            journal['status'] = 'finished'
            journal['archive'] = requests.put(s3, base['Bucket'], 'jobs/evaluation-queue-results', requests.encoded(journal))
            save(path, journal)
    finally:
        client.flush(timeout=10)


if __name__ == '__main__':
    main()
