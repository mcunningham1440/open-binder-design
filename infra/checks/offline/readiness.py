"""Offline acquisition receipts, bounded model control and launch ordering."""
from contextlib import ExitStack, nullcontext, redirect_stdout
import hashlib
import io
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from types import SimpleNamespace
from unittest.mock import patch

from infra import run
from infra.aws import campaign
from infra.checks.fixtures import freebindcraft
from infra.checks.readiness import models, native_evaluation
from infra.inputs.config import ROOT as PROJECT
from infra.runtime import readiness as ready

PDB = 'ATOM      1  CA  ALA B   1       1.000   2.000   3.000  1.00 80.00           C\n' * 3


def rejected(action):
    try:
        action()
    except (ValueError, FileNotFoundError):
        return
    raise AssertionError('Invalid readiness evidence was accepted')


def receipts(folder):
    root, project = folder / 'models', folder / 'project'
    (root / 'suite').mkdir(parents=True)
    (root / 'suite-assets.sha256').write_text('verified offline immutable assets\n')
    # Actual source dependencies, isolated so mutation cases cannot edit this checkout.
    paths = ['infra/runtime/readiness.py', 'infra/checks/fixtures/stage.py', 'infra/checks/fixtures/freebindcraft.py',
             'infra/checks/readiness/native_evaluation.py', 'infra/runtime/evaluation/transfer.py', 'infra/runtime/evaluation/batches.py', 'infra/runtime/sandbox.py',
             'agent/sandbox.py', 'infra/image/esmfold2_patch.py', 'config/experiment.json',
             'config/evaluation.json', 'infra/checks/fixtures/evaluation/1BRS-CF.pdb',
             'infra/image/build/suite.json', 'targets/' + run.load_plan()['target'] + '/SHA256SUMS']
    for name in paths:
        target = project / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(PROJECT / name, target)
    plan_path = project / 'config/experiment.json'
    fixture_plan = json.loads(plan_path.read_text())
    plan_path.write_text(json.dumps({**fixture_plan, 'instance_type': 'p5.4xlarge'}))
    shutil.copytree(PROJECT / 'evaluation', project / 'evaluation')
    override = folder / 'override.py'; override.write_text('offline patch identity')
    spec = json.loads((project / 'infra/image/build/suite.json').read_text())['models']
    for name in spec:
        (root / 'suite' / (name + '.json')).write_text(json.dumps({
            'prepared': True, 'image_id': 'offline-' + name, 'gpu_validation': 'not_run'}))
    calls, gpu = [], ['GPU-control, NVIDIA H100, driver-control']
    original_read, original_run = Path.read_text, subprocess.run

    def read(path, *args, **kw):
        return 'MemTotal: 67108864 kB' if str(path) == '/proc/meminfo' else original_read(path, *args, **kw)

    def output(args, **kw):
        if args[0] == 'nvidia-smi':
            return gpu[0]
        assert args[:3] == ['docker', 'image', 'inspect'], args
        return args[-1]

    def execute(args, **kw):
        assert args[0] == 'docker', args
        if args[1] == 'run':
            name = args[args.index('--name') + 1].removeprefix('obd-validate-')
            calls.append(name)
            out = next(x.removesuffix(':/workspace') for x in args if x.endswith(':/workspace'))
            # Real CPU process creates the control artifact; no scientific command executes.
            return original_run([sys.executable, '-c',
                'from pathlib import Path; Path(' + repr(out + '/control.pdb') + ').write_text(' + repr(PDB) + ')'], **kw)
        assert args[1:3] == ['rm', '-f'], args
        return SimpleNamespace(returncode=0)

    with ExitStack() as stack:
        for obj, key, value in [(ready, 'ROOT', root), (ready, 'PROJECT', project),
                (models, 'ROOT', root), (models, 'PROJECT', project), (ready, 'OVERRIDE', override)]:
            stack.enter_context(patch.object(obj, key, value))
        stack.enter_context(patch.object(ready, 'esmfold2_mount'))
        stack.enter_context(patch.object(Path, 'read_text', read))
        stack.enter_context(patch.object(subprocess, 'check_output', output))
        stack.enter_context(patch.object(subprocess, 'run', execute))
        ready.begin('a' * 64)
        for name in spec:
            models.validate(name)
        assert len(calls) == len(spec)
        for name in spec:
            models.validate(name)
        assert len(calls) == len(spec)
        # A service repair invalidates the end-to-end evaluator context, not direct model receipts.
        before = ready.digest(ready.native_context())
        with (project / 'infra/runtime/sandbox.py').open('a') as stream:
            stream.write('\n# offline unrelated service repair\n')
        assert ready.digest(ready.native_context()) != before
        for name in spec:
            models.validate(name)
        assert len(calls) == len(spec)
        first = next(iter(spec))
        receipt = ready.cached_tool(first)
        state_path = root / 'suite' / (first + '.json')
        state = json.loads(state_path.read_text())
        artifact = Path(state['validation_evidence']).parent / receipt['artifacts'][0]['path']
        artifact.write_text('corrupt')
        models.validate(first)
        assert len(calls) == len(spec) + 1
        with patch.dict(models.COMMANDS, {first: models.COMMANDS[first] + '\n# different model command'}):
            assert ready.cached_tool(first) is None
            assert ready.cached_tool('ef2inv') is not None
        # Legacy, new acquisition, changed hardware and changed assets each reject reuse.
        receipt_path = Path(json.loads(state_path.read_text())['validation_evidence'])
        original = receipt_path.read_text()
        legacy = json.loads(original); legacy.pop('inputs')
        receipt_path.write_text(json.dumps(legacy)); assert ready.cached_tool(first) is None
        receipt_path.write_text(original)
        ready.begin('b' * 64); assert ready.cached_tool(first) is None
        ready.begin('a' * 64)
        gpu[0] += '-new'; assert ready.cached_tool(first) is None
        gpu[0] = gpu[0].removesuffix('-new')
        plan_path = project / 'config/experiment.json'
        original_plan = plan_path.read_text()
        plan = json.loads(original_plan)
        plan_path.write_text(json.dumps({**plan, 'instance_type': 'g6e.2xlarge'}))
        rejected(ready.identity)  # H100 cannot satisfy an L40S plan.
        h100 = gpu[0]
        gpu[0] = 'GPU-l40s-control, NVIDIA L40S, driver-control'
        assert ready.identity() == gpu[0] and ready.cached_tool(first) is None
        for invalid in ('GPU-control, NVIDIA L4, driver-control', gpu[0] + '\n' + gpu[0]):
            gpu[0] = invalid
            rejected(ready.identity)
        plan_path.write_text(original_plan)
        gpu[0] = 'GPU-l40s-control, NVIDIA L40S, driver-control'
        rejected(ready.identity)  # L40S cannot satisfy an H100 plan either.
        gpu[0] = h100
        manifest = root / 'suite-assets.sha256'; original_manifest = manifest.read_text()
        manifest.write_text('changed'); assert ready.cached_tool(first) is None
        manifest.write_text(original_manifest)
        registry = {'cpu_image': 'open-binder-design-analysis:pinned', 'models': {name: {'image_id': 'offline-' + name,
                    'env': item['env'], 'gpu_validated': True} for name, item in spec.items()}}
        (root / 'suite/registry.json').write_text(json.dumps(registry))
        native = {'passed': True, 'context_sha256': ready.digest(ready.native_context()),
                  'archive': {'sha256': 'offline-archive'}}
        ready.record(native)
        ready.check()
        override.write_text('changed patch'); rejected(ready.check)
    print('Offline model receipts: unchanged reuse; unrelated repair; corruption, command, scope, GPU, assets and patch invalidation passed.')


def bounded_control(folder):
    # Labelled CPU stand-in for the pinned upstream entrypoint. It deliberately never accepts a design.
    source = b'''import numpy as np
attempts = []
### start design loop
while True:
    seed = int(np.random.randint(0, high=999999, size=1, dtype=int)[0])
    attempts.append(seed)
    if len(attempts) > 2: raise RuntimeError('Unbounded acceptance retry')
'''
    with patch.object(freebindcraft, 'SOURCE_SHA256', hashlib.sha256(source).hexdigest()):
        namespace = {}
        exec(compile(freebindcraft.bounded_source(source), '<offline-control>', 'exec'), namespace)
        assert namespace['attempts'] == [0]
        rejected(lambda: freebindcraft.bounded_source(source + b'\n'))
    path = folder / 'design/Trajectory/LowConfidence/control.pdb'
    path.parent.mkdir(parents=True); path.write_text(PDB)
    assert freebindcraft.verify_outputs(folder / 'design') == [path]
    path.write_text(PDB.replace('   1.000', '     nan')); rejected(lambda: freebindcraft.verify_outputs(folder / 'design'))
    print('Offline FreeBindCraft control: one fixed-seed attempt despite rejection, source pin and finite binder coordinates passed.')


def transitions(folder):
    state = {'phase': 'acquired', 'configured_at': 1, 'snapshot': 'offline-snapshot'}
    plan = run.load_plan()
    commands, events = {}, []
    native_context = {'scope': 'offline', 'gpu': 'H100'}
    native = {'passed': True, 'context_sha256': ready.digest(native_context), 'archive': {'sha256': 'offline'}}

    def send(host, command, timeout):
        key = str(len(commands)); commands[key] = command
        events.append(command)
        return key

    def status(host, command):
        text = commands[command]
        if '--native-context' in text:
            return json.dumps(native_context)
        if '-m infra.checks.readiness.native_evaluation' in text:
            return json.dumps(native)
        return '{}'

    with patch.object(run, 'STATE', folder / 'run.json', create=True), patch.object(run, 'plan', plan, create=True), \
            patch.object(campaign, 'state', {'outputs': {'InstanceId': 'gpu'}, 'deadline': '2099-01-01T00:00:00'}, create=True), \
            patch.object(campaign, 'base', {'ControllerInstanceId': 'cpu'}, create=True), \
            patch.object(campaign, 'send', side_effect=send), patch.object(campaign, 'await_command'), \
            patch.object(run, 'remote_status', side_effect=status), \
            patch.object(campaign, 'check', side_effect=lambda **kw: events.append('service-checks')):
        run.advance(state)
        assert events.index('service-checks') < next(i for i, v in enumerate(events) if '-m infra.checks.readiness.models ' in v)
        assert not any('baseline.sh' in x for x in events)
        run.advance(state)
        assert state['phase'] == 'validating-evaluation'
        run.advance(state)
        assert state['phase'] == 'ready'
        assert any('--record-native' in x for x in events)
        failed = {'phase': 'acquired', 'configured_at': 1, 'snapshot': 'offline-snapshot'}
        before = sum('-m infra.checks.readiness.models ' in x for x in events)
        with patch.object(campaign, 'check', side_effect=ValueError('offline service failure')):
            rejected(lambda: run.advance(failed))
        assert sum('-m infra.checks.readiness.models ' in x for x in events) == before
    print('Offline canonical launch: service checks precede inference, stock baseline removed, exact evaluator and final receipt gate required.')


def native_receipt(folder):
    state_dir = folder / 'native'; state_dir.mkdir()
    (state_dir / 'aws.json').write_text(json.dumps({'Region': 'us-west-2', 'ControllerSecretArn': 'offline-reference'}))
    scores = {'status': 'complete', 'missing_predictions': [], 'prompt_score': 0,
              'designs': [{'models': {'fast': {}, 'full': {}, 'protenix': {}}} for _ in range(2)]}
    submissions, flushes, scoring_calls = [], [], []
    cpu_scoring = {'dockq_json_self': 1.0, 'tm_self': 1.0, 'purpose': 'Intercepted CPU control'}

    def execute(command, **kw):
        if 'from evaluation.grade import dockq, tm_score' in command:
            assert 'use_numbering=True' in command
            scoring_calls.append(command)
            return SimpleNamespace(exit_code=0, output=json.dumps(cpu_scoring))
        return SimpleNamespace(exit_code=0,
            output=json.dumps(scores) if command == 'cat /workspace/evaluation/scores.json' else '')

    def call(method, **kw):
        assert method == 'finalize', method
        return {'artifact': 'offline://control', 'sha256': 'control-archive'}

    def batches(backend, state, status, deadline):
        assert state['cpu_scoring'] == cpu_scoring
        assert state['execution_mode'] == 'design_batches_v1' and state['designs'] == ['d001', 'd002']
        assert state['seeds'] == state['policy']['seeds'] and len(state['seeds']) == 5
        submissions.append(deadline)
        state['jobs'] = {f'{design}-{model}-{seed}': {'state': 'succeeded'}
                         for design in state['designs'] for model in state['policy']['models'] for seed in state['seeds']}

    backend = SimpleNamespace(register=lambda timing: None, execute=execute, call=call,
        upload_files=lambda files: [SimpleNamespace(error=None) for _ in files])
    service = SimpleNamespace(get_secret_value=lambda **kw: {'SecretString': '{}'})
    with patch.object(native_evaluation, 'STATE_DIR', state_dir), \
            patch.object(native_evaluation.boto3, 'client', return_value=service), \
            patch.object(native_evaluation, 'configured_sandbox', return_value=backend), \
            patch.object(native_evaluation, 'run_batches', side_effect=batches), \
            patch.object(native_evaluation, 'Client', return_value=SimpleNamespace(flush=lambda **kw: flushes.append(True))), \
            patch.object(native_evaluation, 'tracing_context', side_effect=lambda **kw: nullcontext()), \
            patch.object(native_evaluation, 'trace', side_effect=lambda *a, **kw: nullcontext()):
        out = io.StringIO()
        with redirect_stdout(out):
            native_evaluation.main('readiness-control', 'a' * 64)
        receipt = json.loads(out.getvalue().strip().splitlines()[-1])
        assert receipt['passed'] and receipt['context_sha256'] == 'a' * 64
        assert receipt['cpu_scoring'] == cpu_scoring and len(scoring_calls) == 1
        assert len(submissions) == 1 and flushes
        with redirect_stdout(io.StringIO()):
            native_evaluation.main('readiness-control', 'a' * 64)
        assert len(submissions) == 1, 'Completed exact control was resubmitted'
        assert len(scoring_calls) == 1, 'Completed CPU scoring was repeated'
        with patch.object(backend, 'execute', return_value=SimpleNamespace(exit_code=7, output='CPU scoring control failed')):
            try:
                native_evaluation.main('readiness-scoring-failed', 'c' * 64)
            except RuntimeError:
                pass
            else:
                raise AssertionError('Failed CPU scoring authorized native prediction')
        assert len(submissions) == 1
        rejected(lambda: native_evaluation.main('readiness-control', 'b' * 64))
    print('Offline native evaluator: two-design/five-seed batch runner, complete scoring, archive receipt and same-context resume passed.')


if __name__ == '__main__':
    with tempfile.TemporaryDirectory(prefix='obd-readiness-') as directory, \
            patch('socket.socket.connect', side_effect=AssertionError('Network forbidden')):
        folder = Path(directory)
        receipts(folder)
        bounded_control(folder)
        transitions(folder)
        native_receipt(folder)
