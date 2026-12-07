"""GPU readiness through a two-design/five-seed batch and the selected target MSA.

The experimental barstar sequence is an infrastructure control, not a submitted
scientific binder. Run only after hardware acquisition, before the scientific clock.
"""
import argparse
from dataclasses import asdict
import json
import os
from pathlib import Path
import re
import time

import boto3
from langsmith import Client, trace, tracing_context

from infra.runtime.evaluation.transfer import execute, upload
from infra.runtime.evaluation.batches import run as run_batches
from agent.controller import STATE_DIR, ThreadTiming
from evaluation.grade import protein_chains
from agent.sandbox import configured_sandbox
from agent.supervisor import save


def main(thread, context_sha256, request=None, budget_seconds=5400):
    if not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', thread):
        raise ValueError('Invalid readiness thread')
    if not re.fullmatch(r'[a-f0-9]{64}', context_sha256):
        raise ValueError('Invalid readiness context')
    config = json.loads((STATE_DIR / 'aws.json').read_text())
    secret = boto3.client('secretsmanager', region_name=config['Region']).get_secret_value(SecretId=config['ControllerSecretArn'])
    os.environ.update(json.loads(secret['SecretString']))
    from agent.tracing import activate_project
    activate_project(config)
    evidence = STATE_DIR / (thread + '.json')
    from infra.inputs.config import evaluation_policy
    # Fixed, labelled readiness controls; these are not final campaign seeds.
    policy = {**(request['policy'] if request else evaluation_policy()), 'num_designs': 2, 'seeds': [4294967295, 104729, 4000000000, 17, 8675309],
              'seed_generation': 'fixed_readiness_control'}
    state = json.loads(evidence.read_text()) if evidence.exists() else {
        'timing': asdict(ThreadTiming(budget_seconds=budget_seconds)), 'jobs': {}, 'policy': policy,
        'execution_mode': 'design_batches_v1', 'designs': ['d001', 'd002'], 'seeds': policy['seeds'],
        'context_sha256': context_sha256}
    if state['policy'] != policy or state.get('context_sha256') != context_sha256:
        raise ValueError('Readiness policy changed')
    if state.get('passed'):
        print(json.dumps(receipt(state))); return
    save(evidence, state)
    backend = configured_sandbox(STATE_DIR, thread)
    client = Client(tracing_sampling_rate=1.0)
    try:
        with tracing_context(enabled=True, client=client, project_name=os.environ.get('LANGSMITH_PROJECT', 'open-binder-design')), trace(
                'native-evaluator-readiness', inputs={'thread': thread, 'purpose': 'Infrastructure control, not a design campaign'}):
            backend.register(ThreadTiming(**state['timing']))
            if not state.get('cpu_scoring'):
                # Prediction controls omit designed poses. Exercise the real
                # DockQ JSON/TM-align path separately before any scientific clock.
                upload(backend, '/workspace/scoring-control.pdb',
                       Path('infra/checks/fixtures/evaluation/1BRS-CF.pdb').read_bytes())
                result = execute(backend, '''python - <<'PY'
import json
from evaluation.grade import dockq, tm_score
from evaluation.poses import protein_chains, write_chains
fixture = '/workspace/scoring-control.pdb'
score = dockq(fixture, fixture, '/workspace/scoring-control.log', use_numbering=True)
chains = protein_chains(fixture)
binder = '/workspace/scoring-binder.pdb'
write_chains([('A', chains['A'][1])], binder)
diversity = tm_score(binder, binder, '/workspace/scoring-tm.log')
assert abs(score - 1) < 1e-6 and abs(diversity - 1) < 1e-6
print(json.dumps({'dockq_json_self': score, 'tm_self': diversity,
                  'purpose': 'Labelled native CPU scoring control; not a design'}))
PY''')
                state['cpu_scoring'] = json.loads(result.strip().splitlines()[-1])
                save(evidence, state)
            if state.get('scores'):
                state['archive'] = backend.call('finalize')
                state['passed'] = True; state['verified_at'] = time.time(); save(evidence, state)
                print(json.dumps(receipt(state))); return
            if not state.get('prepared'):
                sequence = protein_chains('infra/checks/fixtures/evaluation/1BRS-CF.pdb')['A'][2]
                # The second labelled control changes both sequence and length;
                # it is a truncated barstar control, never a scientific design.
                csv = 'binder_sequence,design_method,target_region,confidence,complex_pdb\n'
                csv += ''.join(s + ',infrastructure control,selected target,not a design,\n'
                               for s in (sequence, sequence[:50]))
                upload(backend, '/workspace/submission/outputs/binders.csv', csv.encode())
                upload(backend, '/workspace/evaluation-policy.json', json.dumps(policy).encode())
                execute(backend, 'rm -rf /workspace/evaluation\npython -m evaluation.grade prepare '
                    '/workspace/submission /workspace/evaluation /workspace/evaluation-policy.json '
                    '/data/target/scoring_construct.fasta /data/target/msa/scoring_construct.a3m')
                state['prepared'] = True; save(evidence, state)
            run_batches(backend, state, evidence,
                        state['timing']['started_at'] + state['timing']['budget_seconds'])
            graded = backend.execute('python -m evaluation.grade grade /workspace/evaluation', timeout=240)
            assert graded.exit_code == 0, graded.output[-2000:]
            scores = json.loads(execute(backend, 'cat /workspace/evaluation/scores.json'))
            assert scores['status'] == 'complete' and not scores['missing_predictions']
            assert len(state['jobs']) == 30 and all(j['state'] == 'succeeded' for j in state['jobs'].values())
            assert len(scores['designs']) == 2 and all(len(d['models']) == 3 for d in scores['designs'])
            state['scores'] = scores
            save(evidence, state)
            state['archive'] = backend.call('finalize')
            state['passed'] = True; state['verified_at'] = time.time(); save(evidence, state)
    finally:
        client.flush(timeout=10)
    print(json.dumps(receipt(state)))


def receipt(state):
    return {key: state[key] for key in ('passed', 'context_sha256', 'archive', 'verified_at', 'cpu_scoring')}


if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__); p.add_argument('--thread', required=True); p.add_argument('--context-sha256', required=True)
    a = p.parse_args(); main(a.thread, a.context_sha256)
