"""Offline source layout, deployment roundtrip and all five reviewed target packages."""
import ast
import hashlib
import io
import json
import os
from pathlib import Path
import re
import runpy
import shutil
import socket
import subprocess
import sys
import tarfile
import tempfile
import tomllib

from infra.aws.bundle import fingerprint, source_archive, source_files
from infra.inputs.config import PLAN, ROOT, evaluation_policy, load_plan, gpu_model
from infra.inputs.target import TARGETS, TARGET_COPIES, verify


def layout():
    allowed = {'README.md', '__init__.py', 'prepare.py', 'run.py'}
    assert {p.name for p in (ROOT / 'infra').iterdir() if p.is_file()} <= allowed
    assert not any((ROOT / name).exists() for name in ('src', 'examples', 'prompts', 'results'))
    files = source_files()
    roots = {'agent', 'evaluation', 'infra'}
    for path in files:
        if path.suffix == '.py':
            tree = ast.parse(path.read_text(), filename=str(path))
            for node in ast.walk(tree):
                imports = ([node.module or ''] if isinstance(node, ast.ImportFrom) else
                           [item.name for item in node.names] if isinstance(node, ast.Import) else [])
                for name in imports:
                    assert not name.startswith('infra.checks.offline'), (path, name)
                    first = name.split('.')[0]
                    assert first not in {'dev', 'protein_binders'}, (path, name)
                    if path.is_relative_to(ROOT / 'evaluation'):
                        assert first not in {'agent', 'infra'}, (path, name)
                    if first in roots:
                        module = ROOT / name.replace('.', '/')
                        assert module.with_suffix('.py').is_file() or (module / '__init__.py').is_file(), (path, name)
        if path.suffix in ('.py', '.sh'):
            source = path.read_text()
            for name in re.findall(r'\b(?:infra|agent|evaluation)/[\w/.-]+\.(?:py|sh|Dockerfile)\b', source):
                assert (ROOT / name).is_file(), (path, name)
            for name in re.findall(r'\b-m ((?:infra|agent|evaluation)\.[\w.]+)', source):
                assert (ROOT / name.replace('.', '/')).with_suffix('.py').is_file(), (path, name)
        if path.suffix == '.sh':
            subprocess.run(['bash', '-n', str(path)], check=True)
    archive = source_archive()
    assert archive == source_archive(), 'Source archive must be deterministic'
    with tarfile.open(fileobj=io.BytesIO(archive), mode='r:gz') as source:
        expected = {p.relative_to(ROOT).as_posix() for p in files}
        assert set(source.getnames()) == expected
        assert all(name.split('/')[0] not in {'dev', 'notes', '.open-binder-design', 'publication', 'literature'} for name in expected)
        assert 'campaign-literature/manifest.json' in expected
        assert not any(name.startswith('infra/checks/offline/') or name == 'infra/checks/__main__.py' for name in expected)
        with tempfile.TemporaryDirectory(prefix='obd-package-') as temporary:
            source.extractall(temporary, filter='data')
            # Exercise a retained checkout upgrade through the actual installer.
            deployed = Path(temporary)
            retired = 'retired' + '.py'
            (deployed / 'infra' / retired).write_text('obsolete deployment source\n')
            shutil.copytree(deployed / 'campaign-literature', deployed / 'literature')
            retained = deployed / '.open-binder-design/retained'
            retained.parent.mkdir(exist_ok=True)
            retained.write_text('immutable campaign state')
            bundle_path = deployed / '.open-binder-design/source.tar.gz'
            bundle_path.write_bytes(archive)
            subprocess.run([sys.executable, '-m', 'infra.runtime.source', str(bundle_path)],
                           cwd=deployed, check=True)
            assert not (deployed / 'infra' / retired).exists()
            assert not (deployed / 'literature').exists()
            assert retained.read_text() == 'immutable campaign state'
            backups = list((deployed / '.open-binder-design/source-history').glob('*.tar.gz'))
            assert len(backups) == 1
            with tarfile.open(backups[0], 'r:gz') as saved:
                assert saved.extractfile('infra/' + retired).read() == b'obsolete deployment source\n'
                for path in (deployed / 'campaign-literature').rglob('*'):
                    if path.is_file():
                        name = 'literature/' + path.relative_to(deployed / 'campaign-literature').as_posix()
                        assert saved.extractfile(name).read() == path.read_bytes()
            subprocess.run([sys.executable, '-m', 'infra.runtime.source', str(bundle_path)],
                           cwd=deployed, check=True)
    plan = load_plan()
    other = 'vegfa' if plan['target'] == 'tnfa' else 'tnfa'
    queued = {**plan, 'evaluation_mode': 'immediate', 'evaluation_queue': [
        {'target': other, 'request': {'artifact': 's3://offline/jobs/request', 'sha256': 'a' * 64}}]}
    with tarfile.open(fileobj=io.BytesIO(source_archive(queued)), mode='r:gz') as source:
        names = set(source.getnames())
        assert names == {p.relative_to(ROOT).as_posix() for p in source_files(queued)}
        assert {name.split('/')[1] for name in names if name.startswith('targets/')} == {plan['target'], other}
        assert 'campaign-literature/manifest.json' in names
        assert not any(name.startswith(('publication/', 'literature/')) for name in names)
        digest = hashlib.sha256()
        for name in sorted(names):
            digest.update(name.encode() + b'\0')
            digest.update(source.extractfile(name).read())
        assert digest.hexdigest() == fingerprint(queued)
        with tempfile.TemporaryDirectory(prefix='obd-queued-package-') as temporary:
            source.extractall(temporary, filter='data')
            (Path(temporary) / 'config/experiment.json').write_text(json.dumps(queued))
            result = subprocess.check_output([sys.executable, '-m', 'infra.run', 'preflight'],
                cwd=temporary, env={**os.environ, 'PYTHONPATH': temporary}, text=True)
            assert json.loads(result)['evaluation_requests'] == 1
    print(f'Layout, imports, shell syntax and source upgrade passed: {len(files)} files; {fingerprint()}')


def packaged():
    def forbidden(*args, **kwargs):
        raise AssertionError('Network forbidden during target integration')

    socket.socket.connect = forbidden
    from agent.controller import remote_system_prompt
    from evaluation.prediction_io import prepare
    from infra.inputs.campaign import stage
    from infra.inputs.target import main as install
    from infra.prepare import inputs

    plan = load_plan()
    target = plan['target']
    accession, start, end, _, pdb_ids = TARGETS[target]
    source = ROOT / 'targets' / target
    files, rows = verify(source, target)
    assert (files, rows) == {'trem2': (27, 1783), 'bhrf1': (23, 13), 'tnfa': (80, 2224),
                             'vegfa': (64, 3506), 'egfr': (79, 4882)}[target]
    assert evaluation_policy()['target_copies'] == TARGET_COPIES[target]
    if TARGET_COPIES[target] > 1:
        from evaluation.poses import reference_chains
        from Bio.PDB.MMCIF2Dict import MMCIF2Dict
        reference = json.loads((source / 'scoring_assembly.json').read_text())['reference']
        path = source / reference['file']
        data = MMCIF2Dict(str(path))
        index = data['_pdbx_struct_assembly_gen.assembly_id'].index(reference['assembly_id'])
        assert data['_pdbx_struct_assembly_gen.oper_expression'][index] == '1'
        assert set(reference['chains']) <= set(data['_pdbx_struct_assembly_gen.asym_id_list'][index].split(','))
        sequence = ''.join(line for line in (source / 'scoring_construct.fasta').read_text().splitlines()
                           if not line.startswith('>'))
        assert len(reference_chains(path, reference, sequence)) == TARGET_COPIES[target]
    inputs(plan)
    sys.argv = ['infra/run.py', 'preflight']
    runpy.run_module('infra.run', run_name='__main__')
    policy = evaluation_policy(plan)
    assert policy['target'] == f'{target.upper()} {accession} residues {start}-{end}'
    assert policy['seed_count'] == 5 and 'seeds' not in policy
    sections = tomllib.loads((ROOT / plan['brief_file']).read_text())
    prompt = remote_system_prompt(sections, num_designs=plan['num_designs'],
                                  budget_seconds=plan['design_budget_seconds'])
    assert accession in prompt and 'five random seeds drawn privately' in prompt
    assert 'This machine has one NVIDIA ' + gpu_model(plan) + '-class GPU,' in prompt
    assert '${' not in prompt

    workspace = ROOT.parent / 'local-control'
    workspace.mkdir()
    installed = workspace / 'installed-target'
    sys.argv = ['target', '--destination', str(installed)]
    # The deployed installer uses system Python, not the analysis environment.
    subprocess.run([sys.executable, '-S', '-m', 'infra.inputs.target', '--destination', str(installed)], check=True)
    install()  # Repeated identical installation must preserve the package.
    data = workspace / 'data'
    subprocess.run([sys.executable, '-S', '-c',
        'from pathlib import Path; from infra.inputs.campaign import stage; '
        'stage(Path.cwd(), Path(' + repr(str(data)) + '))'], check=True)
    assert 'one NVIDIA ' + gpu_model(plan) + ' GPU' in (data / 'TOOLS.md').read_text()
    corpus = ROOT / 'campaign-literature'
    assert (data / 'literature/INDEX.md').read_bytes() == (corpus / 'INDEX.md').read_bytes()
    for path in (corpus / 'corpus').iterdir():
        assert (data / 'literature/corpus' / path.name).read_bytes() == path.read_bytes()
    assert not (data / 'campaign-literature').exists()
    public_hashes = {p.relative_to(data): hashlib.sha256(p.read_bytes()).hexdigest()
                     for p in data.rglob('*') if p.is_file()}
    # Upgrading an old installation must remove the formerly public policy.
    (data / 'evaluation.json').write_text(json.dumps(policy))
    policy_path = ROOT / plan['evaluation_policy']
    original_policy = policy_path.read_bytes()
    changed_policy = json.loads(original_policy)
    changed_policy.update(name='private-policy-control', protenix_target_first=False)
    changed_policy['esmfold2'].update(num_loops=99, num_sampling_steps=123)
    try:
        policy_path.write_text(json.dumps(changed_policy))
        stage(ROOT, data)
        assert {p.relative_to(data): hashlib.sha256(p.read_bytes()).hexdigest()
                for p in data.rglob('*') if p.is_file()} == public_hashes
    finally:
        policy_path.write_bytes(original_policy)
    assert not (data / 'evaluation.json').exists()
    for guide in [data / 'TOOLS.md', data / 'PREDICTION_IO.md', *(data / 'model-guides').glob('*.md')]:
        text = guide.read_text().lower()
        assert not any(phrase in text for phrase in
                       ('evaluation.json', 'final evaluator', 'final evaluation', 'final recipe')), guide
    assert (data / 'target/scoring_construct.fasta').read_bytes() == (source / 'scoring_construct.fasta').read_bytes()
    assert {path.stem for path in (data / 'target/pdb').glob('*.cif')} == pdb_ids
    for absent in ('target/SHA256SUMS', 'target/manifest.json', 'target/msa/colabfold-search.tar.gz', 'fixtures'):
        assert not (data / absent).exists(), absent

    sequence = ''.join(line for line in (data / 'target/scoring_construct.fasta').read_text().splitlines()
                       if not line.startswith('>'))
    manifest = workspace / 'control.json'
    msa = data / 'target/msa/scoring_construct.a3m'
    manifest.write_text(json.dumps({'name': target + '-input-control', 'seeds': [0], 'chains': [
        {'id': 'A', 'role': 'target', 'sequence': sequence, 'msa': str(msa)},
        {'id': 'B', 'role': 'binder', 'sequence': 'ACDEFGHIKLMNPQRSTVWY'}]}))
    output = workspace / 'prepared'
    prepare(manifest, output)
    for name in ('fast', 'full_msa'):
        chains = json.loads((output / (name + '.json')).read_text())[0]['sequences']
        assert chains[0]['sequence'] == sequence and len(sequence) == end - start + 1
        if name == 'fast':
            assert chains[0]['msa'] is None
        else:
            assert Path(chains[0]['msa']).read_bytes() == msa.read_bytes()
    chain = json.loads((output / 'protenix.json').read_text())[0]['sequences'][0]['proteinChain']
    assert chain['sequence'] == sequence
    assert (Path(chain['msa']['precomputed_msa_dir']) / 'non_pairing.a3m').read_bytes() == msa.read_bytes()

    from evaluation.grade import prepare_submission, save, COLUMNS
    import csv
    submission = workspace / 'submission/outputs'
    submission.mkdir(parents=True)
    with (submission / 'binders.csv').open('w') as stream:
        writer = csv.DictWriter(stream, fieldnames=COLUMNS)
        writer.writeheader()
        writer.writerow({'binder_sequence': 'ACDEFGHIKLMNPQRSTVWY' * 3})
    save(workspace / 'control-policy.json', {**policy, 'seeds': [0, 1, 2, 3, 4]})
    prepared = workspace / 'final-inputs'
    prepare_submission(submission.parent, prepared, workspace / 'control-policy.json',
                       data / 'target/scoring_construct.fasta', msa)
    manifest = json.loads((prepared / 'd001/input/complex.json').read_text())
    copies = TARGET_COPIES[target]
    assert [c['role'] for c in manifest['chains']] == ['binder'] + ['target'] * copies
    for c in manifest['chains'][1:]:
        assert c['sequence'] == sequence and Path(c['msa']).read_bytes() == msa.read_bytes()
    inputs = json.loads((prepared / 'd001/input/protenix.json').read_text())[0]['sequences']
    assert [c['proteinChain']['sequence'] for c in inputs] == [sequence] * copies + ['ACDEFGHIKLMNPQRSTVWY' * 3]
    mapping = json.loads((prepared / 'd001/protenix-mapping.json').read_text())
    assert mapping[str(copies)] == {'input_chain': 'A', 'structure_chain': chr(65 + copies)}
    if copies > 1:
        assert (data / 'target/scoring_assembly.json').is_file()
        assert hashlib.sha256((prepared / 'target-reference.cif').read_bytes()).hexdigest() == policy['target_reference']['sha256']

    # Keep package selection, source archive and frozen fingerprint in agreement.
    payload = source_archive()
    with tarfile.open(fileobj=io.BytesIO(payload), mode='r:gz') as archive:
        names = set(archive.getnames())
        assert names == {path.relative_to(ROOT).as_posix() for path in source_files()}
        assert {name.split('/')[1] for name in names if name.startswith('targets/')} == {target}
        assert not any(name.startswith(('dev/', 'notes/', '.open-binder-design/', 'publication/', 'literature/')) for name in names)
        extracted = ROOT.parent / 'roundtrip'
        archive.extractall(extracted, filter='data')
    result = subprocess.check_output([sys.executable, '-c',
        'from infra.aws.bundle import fingerprint; print(fingerprint())'], cwd=extracted, text=True)
    assert result.strip() == fingerprint()

    original = PLAN.read_bytes()
    for changes in ({'target': 'unreviewed'}, {'brief_file': 'agent/prompts/targets/' +
                    ('trem2' if target == 'bhrf1' else 'bhrf1') + '.toml'}):
        try:
            PLAN.write_text(json.dumps({**plan, **changes}))
            try:
                load_plan()
            except ValueError:
                pass
            else:
                raise AssertionError('Unreviewed target or mismatched brief accepted')
        finally:
            PLAN.write_bytes(original)
    original_checksums = (installed / 'SHA256SUMS').read_bytes()
    (installed / 'SHA256SUMS').write_text('different installed package\n')
    try:
        install()
    except ValueError as exc:
        assert 'existing different target package' in str(exc)
    else:
        raise AssertionError('A different installed package was overwritten')
    assert (installed / 'SHA256SUMS').read_text() == 'different installed package\n'
    (installed / 'SHA256SUMS').write_bytes(original_checksums)
    print(f'Offline {target.upper()} passed: package, brief, preflight, installation, curated staging, '
          'three predictor inputs, standard-library host installation/staging, archive/fingerprint parity and selection rejection; no inference.')


def check():
    layout()
    original = PLAN.read_bytes()
    for target in TARGETS:
        plan = {**load_plan(), 'target': target, 'brief_file': f'agent/prompts/targets/{target}.toml',
                'instance_type': 'g6e.2xlarge' if target == 'egfr' else 'p5.4xlarge'}
        with tempfile.TemporaryDirectory(prefix='obd-target-' + target + '-') as temporary:
            project = Path(temporary) / 'project'
            project.mkdir()
            with tarfile.open(fileobj=io.BytesIO(source_archive(plan)), mode='r:gz') as archive:
                archive.extractall(project, filter='data')
            (project / 'config/experiment.json').write_text(json.dumps(plan, indent=2) + '\n')
            subprocess.run([sys.executable, '-P', str(Path(__file__).resolve()), '--packaged'],
                           cwd=project, env={**os.environ, 'PYTHONPATH': str(project)}, check=True)
    assert PLAN.read_bytes() == original


if __name__ == '__main__':
    packaged() if sys.argv[1:] == ['--packaged'] else check()
