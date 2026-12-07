"""Acquisition-scoped GPU receipts; unrelated sandbox repairs retain model results."""
import argparse
import base64
import hashlib
import inspect
import json
from pathlib import Path
import re
import subprocess
import time
from infra.inputs.config import gpu_model
from infra.image.esmfold2_patch import OVERRIDE, mount as esmfold2_mount

ROOT = Path('/opt/open-binder-design-models')
PROJECT = Path('/opt/open-binder-design/project')


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def hashes(paths):
    return {str(p): hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(paths)}


def identity():
    value = subprocess.check_output(['nvidia-smi', '--query-gpu=uuid,name,driver_version',
                                    '--format=csv,noheader'], text=True).strip()
    expected = gpu_model(json.loads((PROJECT / 'config/experiment.json').read_text()))
    rows = value.splitlines()
    if (len(rows) != 1 or len(rows[0].split(',')) != 3
            or expected not in rows[0].split(',')[1].strip().split()):
        raise ValueError('This experiment requires exactly one NVIDIA ' + expected)
    return value


def image(reference):
    return subprocess.check_output(['docker', 'image', 'inspect', '--format', '{{.Id}}', reference], text=True).strip()


def begin(scope):
    if not re.fullmatch(r'[a-f0-9]{64}', scope):
        raise ValueError('Invalid acquisition scope')
    path = ROOT / 'suite/readiness-context.json'
    path.write_text(json.dumps({'scope': scope}) + '\n')
    return context()


def context():
    saved = json.loads((ROOT / 'suite/readiness-context.json').read_text())
    manifest = ROOT / 'suite-assets.sha256'
    if not manifest.is_file():
        manifest = ROOT / 'manifest.sha256'
    return {'scope': saved['scope'], 'gpu': identity(),
            'assets_sha256': hashlib.sha256(manifest.read_bytes()).hexdigest()}


def tool_inputs(name):
    from infra.checks.readiness import models
    spec = json.loads((PROJECT / 'infra/image/build/suite.json').read_text())['models'][name]
    state = json.loads((ROOT / 'suite' / (name + '.json')).read_text())
    if not state.get('prepared') or image(state['image_id']) != state['image_id']:
        raise ValueError('Prepared image identity changed: ' + name)
    sources = [PROJECT / 'infra/runtime/readiness.py', PROJECT / 'infra/checks/fixtures/stage.py']
    if name == 'freebindcraft':
        sources.append(PROJECT / 'infra/checks/fixtures/freebindcraft.py')
    fixtures = Path('/opt/open-binder-design/checks/fixtures')
    return {**context(), 'schema': 2, 'image_id': state['image_id'], 'spec': spec,
            'command': models.COMMANDS[name], 'sources': hashes(sources),
            'runner_sha256': hashlib.sha256(inspect.getsource(models.validate).encode()).hexdigest(),
            'fixtures': hashes(p for p in fixtures.rglob('*') if p.is_file())}


def cached_tool(name, inputs=None):
    """Old receipts, failures, changed inputs and lost/corrupt outputs never authorize reuse."""
    inputs = tool_inputs(name) if inputs is None else inputs
    state = json.loads((ROOT / 'suite' / (name + '.json')).read_text())
    try:
        path = Path(state['validation_evidence'])
        if not path.resolve().is_relative_to((ROOT / 'suite/validation' / name).resolve()):
            return None
        result = json.loads(path.read_text())
        if (state.get('gpu_validation') != 'passed' or not result.get('passed')
                or result.get('exit_code') != 0 or result.get('image_id') != inputs['image_id']
                or result.get('inputs') != inputs or not result.get('artifacts')):
            return None
        for item in result['artifacts']:
            artifact = path.parent / item['path']
            if (not artifact.resolve().is_relative_to(path.parent.resolve())
                    or hashlib.sha256(artifact.read_bytes()).hexdigest() != item['sha256']):
                return None
        return result
    except (OSError, ValueError, KeyError, TypeError):
        return None


def native_context(request=None):
    esmfold2_mount()
    plan = json.loads((PROJECT / 'config/experiment.json').read_text())
    sources = [PROJECT / name for name in ('infra/runtime/readiness.py', 'infra/checks/readiness/native_evaluation.py',
        'infra/runtime/evaluation/transfer.py', 'infra/runtime/evaluation/batches.py', 'infra/runtime/sandbox.py', 'agent/sandbox.py',
        'infra/image/esmfold2_patch.py', 'config/experiment.json', 'config/evaluation.json',
        'infra/checks/fixtures/evaluation/1BRS-CF.pdb')]
    sources += list((PROJECT / 'evaluation').glob('*.py'))
    sources += [PROJECT / 'targets' / (request['target'] if request else plan['target']) / 'SHA256SUMS', OVERRIDE]
    manifest = ROOT / 'suite-assets.sha256'
    if not manifest.exists():
        manifest = ROOT / 'manifest.sha256'
    weights = sorted(row for row in manifest.read_text().splitlines()
                     if '  weights/esmfold2/' in row or '  weights/protenix/' in row)
    return {**context(), 'weights_sha256': digest(weights),
        **({'evaluation_inputs': request['inputs']['sha256'], 'policy': request['policy']} if request else {}),
        'sources': hashes(sources), 'images': {name: image(tag) for name, tag in
        [('esmfold2', 'open-binder-design-esmfold2:pinned'), ('protenix', 'open-binder-design-protenix-v2:pinned'),
         ('analysis', 'open-binder-design-analysis:pinned')]}}


def toolkit():
    spec = json.loads((PROJECT / 'infra/image/build/suite.json').read_text())['models']
    registry = json.loads((ROOT / 'suite/registry.json').read_text())
    if set(registry['models']) != set(spec) or registry.get('cpu_image') != image('open-binder-design-analysis:pinned'):
        raise ValueError('Complete toolkit is not exposed')
    receipts = {}
    for name in spec:
        result = cached_tool(name)
        if not result or registry['models'][name] != {
                'image_id': result['image_id'], 'env': spec[name]['env'], 'gpu_validated': True}:
            raise ValueError('Current GPU evidence missing: ' + name)
        receipts[name] = digest(result)
    return receipts


def record(native):
    if (native.get('context_sha256') != digest(native_context()) or not native.get('passed')
            or not native.get('archive', {}).get('sha256')):
        raise ValueError('Current native evaluator evidence missing')
    evidence = {'schema': 2, 'context': context(), 'tools': toolkit(),
                'native': native, 'verified_at': time.time()}
    (ROOT / 'suite/campaign-ready.json').write_text(json.dumps(evidence, indent=2) + '\n')
    return check()


def check():
    evidence = json.loads((ROOT / 'suite/campaign-ready.json').read_text())
    if (evidence.get('schema') != 2 or evidence['context'] != context()
            or evidence['tools'] != toolkit()
            or not evidence['native'].get('passed') or not evidence['native'].get('archive', {}).get('sha256')
            or evidence['native']['context_sha256'] != digest(native_context())):
        raise ValueError('Readiness inputs changed; rerun affected checks')
    return evidence


if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    group = p.add_mutually_exclusive_group()
    group.add_argument('--begin')
    group.add_argument('--native-context', action='store_true')
    group.add_argument('--record-native', help='Trusted controller receipt, base64 JSON')
    a = p.parse_args()
    result = (begin(a.begin) if a.begin else native_context() if a.native_context else
              record(json.loads(base64.b64decode(a.record_native))) if a.record_native else check())
    print(json.dumps(result, sort_keys=True))
