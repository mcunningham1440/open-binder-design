"""Live CPU sandbox/archive integration; does not submit GPU jobs or call a model."""
import hashlib
import json
from pathlib import Path
import tempfile
from uuid import uuid4

import boto3

from infra.runtime.evaluation.transfer import execute, extract, upload
from agent.controller import STATE_DIR, ThreadTiming
from agent.sandbox import configured_sandbox


def main():
    thread = 'cpu-transfer-' + uuid4().hex[:10]
    source = configured_sandbox(STATE_DIR, thread)
    timing = ThreadTiming(budget_seconds=600)
    source.register(timing)
    source.register(timing)
    try:
        source.register(ThreadTiming(started_at=timing.started_at, budget_seconds=601))
    except ValueError as exc:
        assert 'immutable' in str(exc).lower(), exc
    else:
        raise AssertionError('Changed campaign budget accepted')
    report = b'CPU archive transfer integration, not a scientific submission.\n' * 40000
    upload(source, '/workspace/outputs/report.md', report)
    upload(source, '/workspace/outputs/binders.csv', b'binder_sequence,design_method,target_region,confidence,complex_pdb\n')
    # Receipt replay must return the recorded response without replaying a side effect.
    request = dict(command='echo once >> /workspace/once.txt; cat /workspace/once.txt',
                   request_id='cpu-receipt', timeout=30)
    first = source.call('execute', **request)
    assert first == source.call('execute', **request) and first['output'] == 'once\n'
    assert execute(source, 'wc -l < /workspace/once.txt').strip() == '1'
    try:
        source.call('execute', **{**request, 'command': 'echo changed'})
    except ValueError as exc:
        assert 'changed' in str(exc)
    else:
        raise AssertionError('Changed RPC identity accepted')
    execute(source, 'python -m evaluation.prediction_io --help && command -v TMalign USalign mkdssp mmseqs DockQ && test -r /data/literature/INDEX.md && test -r /data/TOOLS.md')
    assert source.execute('sleep 20; touch /workspace/late', timeout=1).exit_code == 124
    execute(source, 'test ! -e /workspace/late')
    archive = source.call('finalize')
    assert archive == source.call('finalize')
    try:
        source.execute('echo forbidden')
    except ValueError as exc:
        assert 'finalized' in str(exc)
    else:
        raise AssertionError('Finalized workspace is writable')
    config = json.loads((STATE_DIR / 'aws.json').read_text())
    s3 = boto3.client('s3', region_name=config['Region'])
    with tempfile.TemporaryDirectory() as temporary:
        extract(s3, archive, Path(temporary), {'outputs'})
        files = {p.relative_to(temporary).as_posix(): p.read_bytes() for p in Path(temporary).rglob('*') if p.is_file()}
    assert files['outputs/report.md'] == report
    assert set(files) == {'outputs/report.md', 'outputs/binders.csv'}
    try:
        with tempfile.TemporaryDirectory() as temporary:
            extract(s3, {**archive, 'sha256': '0' * 64}, Path(temporary), {'outputs'})
    except ValueError as exc:
        assert 'checksum' in str(exc)
    else:
        raise AssertionError('Archive checksum mismatch accepted')
    destination = configured_sandbox(STATE_DIR, thread + '-eval')
    destination.register(ThreadTiming(budget_seconds=600))
    for name, data in files.items():
        upload(destination, '/workspace/submission/' + name, data)
    actual = execute(destination, 'sha256sum /workspace/submission/outputs/report.md').split()[0]
    assert actual == hashlib.sha256(report).hexdigest()
    evaluation_archive = destination.call('finalize')
    evidence = {'thread': thread, 'cpu_only': True, 'chunked_bytes': len(report),
                'immutable_registration': 'passed', 'rpc_replay': 'passed', 'execution_timeout': 'passed',
                'frozen_submission_transfer': 'passed', 'archive_checksum_rejection': 'passed',
                'source_archive': archive, 'destination_archive': evaluation_archive}
    (STATE_DIR / 'preflight-cpu-checks.json').write_text(json.dumps(evidence, indent=2) + '\n')
    print(json.dumps(evidence, indent=2))


if __name__ == '__main__':
    main()
