"""Restartable design/seed batches with bounded per-unit fallback."""
import hashlib
import json
from pathlib import Path
import shlex
import time

from agent.supervisor import save
from evaluation.batch import DESIGNS_PER_BATCH, batch_id, identity


def plan_batches(state, attempt):
    """Group only units with identical requested seeds; never rerun completed units."""
    for model in state['policy']['models']:
        groups = {}
        for design in state['designs']:
            missing = [seed for seed in state['seeds']
                       if state['jobs'].get(f'{design}-{model}-{seed}', {}).get('state') != 'succeeded'
                       and state.get('failure_counts', {}).get(f'{design}-{model}-{seed}', 0) < 2]
            for seeds in ([[seed] for seed in missing] if attempt else [missing]):
                if not seeds:
                    continue
                if attempt:
                    yield [design], model, seeds
                else:
                    groups.setdefault(tuple(seeds), []).append(design)
        for seeds, designs in groups.items():
            for offset in range(0, len(designs), DESIGNS_PER_BATCH):
                yield designs[offset:offset + DESIGNS_PER_BATCH], model, list(seeds)


def command_args(remote, name, batch):
    return [remote, '/workspace/evaluation', ','.join(batch['designs']),
            batch['model'], name, ','.join(map(str, batch['seeds'])), '/workspace/evaluation-policy.json',
            '--design-batch']


def validate_receipt(receipt, batch, name, revision):
    if receipt is None:
        return
    design = batch['designs']
    expected = {**identity(design, batch['model'], batch['seeds']), 'batch': name, 'source_sha256': revision}
    if any(receipt.get(k) != v for k, v in expected.items()):
        raise ValueError('Batch output provenance changed')
    units = receipt.get('units', {})
    if set(units) != set(design):
        raise ValueError('Batch output design set changed')
    for unit in units.values():
        complete, missing = unit.get('completed', []), unit.get('missing', [])
        if (len(complete + missing) != len(batch['seeds'])
                or any(type(s) is not int for s in complete + missing)
                or set(complete) & set(missing) or set(complete + missing) != set(batch['seeds'])):
            raise ValueError('Batch output seed coverage changed')


def run(backend, state, status, deadline, stop_requested=lambda: False, checkpoint=lambda name: None):
    """One batch in flight; commit a durable checkpoint before admitting the next."""
    from infra.runtime.evaluation.transfer import execute, upload
    if state.get('execution_mode') != 'design_batches_v1':
        raise ValueError('Import archived legacy units before starting a new attempt')
    code = (Path(__file__).resolve().parents[3] / 'evaluation/batch.py').read_bytes()
    revision = hashlib.sha256(code).hexdigest()
    if state.setdefault('batch_source_sha256', revision) != revision:
        raise ValueError('Saved batch source changed')
    remote = '/workspace/evaluation-code/' + revision + '/batch.py'
    upload(backend, remote, code)
    batches = state.setdefault('batches', {})
    for attempt in (0, 1):
        planned = state.setdefault('batch_plans', [])
        if attempt not in planned:
            for design, model, seeds in plan_batches(state, attempt):
                name = batch_id(design, model, seeds, attempt)
                expected = {**identity(design, model, seeds), 'attempt': attempt}
                if name in batches and any(batches[name].get(k) != v for k, v in expected.items()):
                    raise ValueError('Saved batch plan changed')
                batches.setdefault(name, expected)
            planned.append(attempt)
            save(status, state)
        for name, batch in list(batches.items()):
            if batch['attempt'] != attempt:
                continue
            if batch.get('checkpointed'):
                continue
            if batch.get('collected'):
                checkpoint(name)
                batch['checkpointed'] = True
                save(status, state)
                continue
            stop = time.time() >= deadline - 300 or stop_requested()
            if 'job' not in batch:
                if stop:
                    state['paused'] = True
                    save(status, state)
                    return
                batch['job'] = backend.call('submit', job_name=name,
                    environment='protenix' if batch['model'] == 'protenix' else 'esmfold2',
                    command='PYTHONPATH=/opt python ' + shlex.join(command_args(remote, name, batch)),
                    timeout_seconds=state['policy']['job_timeout_seconds'])
                save(status, state)
            job = batch['job']
            while job['state'] in ('queued', 'running', 'cancelling'):
                if time.time() >= deadline - 300 or stop_requested():
                    backend.call('cancel', job_id=job['id'])
                    state['paused'] = True
                job = backend.call('status', job_id=job['id'], wait_seconds=30)
                batch['job'] = job
                save(status, state)
            receipt = json.loads(execute(backend, 'PYTHONPATH=/opt python ' + shlex.join(
                command_args(remote, name, batch) + ['--collect', '--exit-code', str(job.get('exit_code') or 0)])))
            validate_receipt(receipt, batch, name, revision)
            batch['result'] = receipt
            for design in batch['designs']:
                unit = receipt['units'][design] if receipt else None
                for seed in batch['seeds']:
                    key = f'{design}-{batch["model"]}-{seed}'
                    success = bool(unit and seed in unit['completed'])
                    state['jobs'][key] = {**job, 'batch': name, 'state': 'succeeded' if success else 'failed'}
                    # Cancellation/deadline/preemption does not consume a scientific retry.
                    if not success and job['state'] in ('succeeded', 'failed'):
                        counts = state.setdefault('failure_counts', {})
                        counts[key] = counts.get(key, 0) + 1
            batch['collected'] = True
            save(status, state)
            checkpoint(name)
            batch['checkpointed'] = True
            save(status, state)
            if state.get('paused'):
                return
