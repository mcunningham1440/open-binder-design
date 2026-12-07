"""Offline final-evaluator integration: private seeds, interrupted execution and grading.

Cloud/sandbox transports and DockQ/TM-align are intercepted. Coordinates are the
labelled barnase/barstar control and PAE is synthetic; no GPU or model calls.
"""
from contextlib import redirect_stdout
from collections import Counter
import copy
import io
import json
from pathlib import Path
import shlex
import shutil
import tarfile
import tempfile
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
from Bio.PDB import MMCIFIO, MMCIFParser

from evaluation import batch, grade
from infra.checks.diagnostics.scoring import control, assembly_control
from infra.inputs import config
from infra.inputs.config import ROOT, evaluation_policy
from infra.runtime.evaluation import transfer as evaluation_transfer, batches as evaluation_batches


def check():
    """Real portable attempt, scientific preparation/batches/grading; intercepted GPU."""
    from infra.runtime.evaluation import request as requests, transfer, worker
    plan = config.load_plan()
    # Barnase/barstar is a monomer control; oligomer controls run separately below.
    plan.update(target='trem2', brief_file='agent/prompts/targets/trem2.toml', num_designs=6, evaluation_budget_seconds=3600)
    recipe = evaluation_policy(plan)
    seeds = [4294967295, 104729, 4000000000, 17, 8675309]  # Labelled controls.
    with tempfile.TemporaryDirectory(prefix='obd-evaluation-') as temporary:
        root = Path(temporary)
        state_dir, work, data = root / 'controller', root / 'workspace', root / 'data'
        for folder in (state_dir, work, data / 'target/msa'):
            folder.mkdir(parents=True)
        chains, _ = control(root, residues='ACDEFG')
        outputs = root / 'submission/outputs'
        shutil.copytree(outputs, work / 'submission/outputs')
        for name in ('scoring_construct.fasta', 'msa/scoring_construct.a3m'):
            (data / 'target' / name).write_text('>barnase-control\n' + chains['B'][2] + '\n')
        blobs = {}
        def put_object(**kw):
            blobs[kw['Key']] = kw['Body']
        s3 = SimpleNamespace(put_object=put_object, get_object=lambda **kw: {'Body': io.BytesIO(blobs[kw['Key']])})
        source = requests.put(s3, 'offline', 'jobs/submission-control', b'labelled frozen submission control')
        request = dict(schema=1, campaign='control', target=plan['target'], policy=recipe, seeds=seeds,
                       submission=source, inputs=source, science={}, runtime=None, provenance={})
        request['id'] = requests.sha(requests.encoded(request))
        thread = 'eval-' + requests.sha(requests.encoded(['control-worker', request['id']]))[:24]
        status_path = state_dir / 'evaluations' / thread / 'status.json'
        policy_file = work / 'evaluation-policy.json'
        policy_file.write_bytes(requests.encoded({**recipe, 'seeds': seeds}))
        timings, submissions, receipts, native_calls, checkpoints = [], [], {}, [], []
        failures = {'register': True, 'submit': True, 'collect': True, 'route': True}
        retained = {}
        original_route = batch.route

        def route_outputs(*args, **kwargs):
            result = original_route(*args, **kwargs)
            if failures['route']:
                failures['route'] = False
                retained.update({p: grade.digest(p) for p in (work / 'evaluation/d001/fast').rglob('*')
                                 if p.is_file() and 'native' in p.parts})
                assert retained
                raise OSError('offline interruption after routing')
            return result

        def local(value):
            return str(value).replace('/workspace', str(work)).replace('/data', str(data))

        def register(timing):
            assert json.loads(status_path.read_text())['seeds'] == seeds
            timings.append((timing.started_at, timing.budget_seconds))
            if failures['register']:
                failures['register'] = False
                raise OSError('offline registration interruption')

        def upload_files(files):
            for name, contents in files:
                path = Path(local(name)); path.parent.mkdir(parents=True, exist_ok=True); path.write_bytes(contents)
            return [SimpleNamespace(error=None) for _ in files]

        def execute(command, **kwargs):
            words = shlex.split(local(command.split('\n')[-1]))
            if words[:2] == ['PYTHONPATH=/opt', 'python']:
                if failures['collect']:
                    failures['collect'] = False
                    raise OSError('offline collection interruption')
                folder, designs, model, identity, seed_text = words[3:8]
                output = json.dumps(batch.collect(folder, designs.split(','), model,
                    list(map(int, seed_text.split(','))), identity, int(words[-1])))
            elif words[0] == 'cat':
                output = Path(words[1]).read_text()
            elif words[:4] == ['python', '-m', 'evaluation.grade', 'prepare']:
                with redirect_stdout(io.StringIO()) as captured:
                    grade.prepare_submission(*words[4:])
                output = captured.getvalue()
            elif words[:4] == ['python', '-m', 'evaluation.grade', 'grade']:
                with redirect_stdout(io.StringIO()) as captured:
                    grade.grade(Path(words[4]))
                output = captured.getvalue()
            else:
                raise AssertionError(command)
            return SimpleNamespace(exit_code=0, output=output)

        def predictor(command, **kwargs):
            destination = Path(command[command.index('--out_dir') + 1])
            model = ('protenix' if '--variant' not in command else
                     'fast' if command[command.index('--variant') + 1] == 'fast' else 'full')
            requested = list(map(int, command[command.index('--seeds') + 1].split(',')))
            assert set(requested) <= set(seeds)
            assert command[command.index('--mode') + 1] == 'off' and command[command.index('--det') + 1] == '0'
            source = Path(command[command.index('--input') + 1])
            if model == 'protenix':
                assert source.is_dir(), 'Each Protenix design needs its own seed-reset boundary'
                files = sorted(source.glob('*.json'))
                assert all(len(json.loads(p.read_text())) == 1 for p in files)
                inputs = [json.loads(p.read_text())[0] for p in files]
            else:
                inputs = json.loads(source.read_text())
            designs = [item['name' if model == 'protenix' else 'id'] for item in inputs]
            assert 1 <= len(designs) <= 5
            if model == 'protenix':
                assert command[command.index('--dtype') + 1] == 'bf16'
                for design, item in zip(designs, inputs):
                    prepared = item['sequences']
                    assert prepared[0]['proteinChain']['sequence'] == chains['B'][2]
                    assert prepared[1]['proteinChain']['sequence'] == grade.protein_chains(outputs / (design + '.cif'))['A'][2]
            else:
                expected = {'num_loops': '10', 'num_sampling_steps': '68', 'msa_max_depth': '2048',
                            'lm_dropout': '0.3', 'msa_column_mask_rate': '0.1',
                            'remove_insertions': 'true', 'max_sequences': '2048', 'backend': 'shipped'}
                assert all(command[command.index('--' + key) + 1] == value for key, value in expected.items())
            if model != 'protenix':
                assert all(item['seeds'] == requested for item in inputs)
            native_calls.append((designs, model, requested))
            order = ('B', 'A') if model == 'protenix' else ('A', 'B')
            asym = np.repeat([0, 1], [len(chains[c][1]) for c in order])
            pae = np.zeros((len(asym), len(asym)))
            complete = True
            for design in designs:
                # Partial output in one design and no output in another must not
                # cause the successful designs in the same batch to run again.
                emitted = requested
                if model == 'full' and len(requested) > 1:
                    if design == 'd002': emitted = requested[:-1]
                    if design == 'd003': emitted = []
                complete &= emitted == requested
                for seed in emitted:
                    folder = destination / design / f'seed_{seed}' / 'predictions' if model == 'protenix' else destination
                    folder.mkdir(parents=True, exist_ok=True)
                    name = f'{design}__{model}__s{seed}_x0'
                    pose = work / 'submission/outputs' / (design + '.cif')
                    if model == 'protenix':
                        structure = MMCIFParser(QUIET=True).get_structure('control', str(pose))
                        binder, target = structure[0]['A'], structure[0]['B']
                        structure[0].detach_child('A'); structure[0].detach_child('B')
                        target.id, binder.id = 'A', 'B'
                        structure[0].add(target); structure[0].add(binder)
                        writer = MMCIFIO(); writer.set_structure(structure); writer.save(str(folder / (name + '.cif')))
                    else:
                        shutil.copyfile(pose, folder / (name + '.cif'))
                    if model == 'protenix':
                        grade.save(folder / (name + '_full_data_sample_0.json'), {'token_pair_pae': pae.tolist(),
                            'token_asym_id': asym.tolist(), 'atom_to_token_idx': list(range(len(asym)))})
                    else:
                        np.savez(folder / (name + '_pae.npz'), pae=pae, asym_id=asym, mol_type=np.zeros(len(asym), dtype=int))
            return SimpleNamespace(returncode=0 if complete else 1)

        def archive():
            stream = io.BytesIO()
            with tarfile.open(fileobj=stream, mode='w:gz') as tar:
                tar.add(work / 'evaluation', arcname='evaluation')
            return requests.put(s3, 'offline', 'jobs/evaluation-control', stream.getvalue())

        def call(operation, **params):
            if operation == 'finalize':
                assert (work / 'evaluation/scores.json').is_file()
                return archive()
            if operation == 'status':
                return receipts[params['job_id']]
            assert operation == 'submit'
            name = params['job_name']
            if name in receipts:
                return receipts[name]
            words = shlex.split(local(params['command'].split('\n')[-1]))
            folder, designs, model, identity, seed_text, policy_file = words[3:9]
            try:
                result = batch.run(folder, designs.split(','), model, list(map(int, seed_text.split(','))), identity, policy_file)
                code = result['exit_code']
            except OSError as exc:
                assert 'after routing' in str(exc)
                code = 1
            receipts[name] = {'id': name, 'state': 'succeeded' if code == 0 else 'failed', 'exit_code': code}
            submissions.append(name)
            if failures['submit'] and len(submissions) == 3:
                failures['submit'] = False
                raise OSError('offline submission interruption')
            return receipts[name]

        def remote(run, journal, path, name, operation, value):
            if operation == 'stage':
                return {'native_context': {'control': True}, 'hardware': {'gpu': 'H100 control'}}
            assert operation == 'snapshot'
            saved = json.loads(status_path.read_text())
            units = {key: {'files': transfer.unit_hashes(work, *key.split('-'))}
                     for key, job in saved['jobs'].items() if job['state'] == 'succeeded'}
            checkpoints.append(units)
            return {'units': units, 'archive': archive(), 'quiesced': True}

        backend = SimpleNamespace(register=register, upload_files=upload_files, execute=execute, call=call)
        run = {'plan': plan, 'lifecycle': {'id': 'control-worker', 'bucket': 'offline'},
               'design_result': {'status': 'completed'}, 'native_context': {'control': True}, 'evaluation_stop_at': 10000}
        def attempt():
            return worker.run_entry(run, {'request': request}, {}, root / 'queue.json', s3, lambda: False)
        with patch.object(worker, 'STATE_DIR', state_dir), patch.object(worker, 'remote', side_effect=remote), \
                patch.object(worker, 'configured_sandbox', return_value=backend), \
                patch.object(worker.time, 'time', return_value=1000), \
                patch.object(batch.subprocess, 'run', side_effect=predictor), \
                patch.object(batch, 'route', side_effect=route_outputs), \
                patch.object(grade, 'dockq', return_value=1.0) as dockq_calls, patch.object(grade, 'tm_score', return_value=1.0):
            for error in ('registration', 'collection', 'submission'):
                try:
                    attempt()
                except OSError as exc:
                    assert error in str(exc), str(exc)
                else:
                    raise AssertionError('Expected offline interruption')
            result = attempt()
            assert attempt() == result  # Completed attempts never resubmit.
            assert dockq_calls.call_count == 18
            for call_args in dockq_calls.call_args_list:
                assert call_args.kwargs['use_numbering'] is True
        assert len(submissions) == len(native_calls) == 12
        assert len(set(timings)) == 1 and timings[0] == (1000, 3600)
        assert all(grade.digest(path) == checksum for path, checksum in retained.items())
        unit_calls = Counter((d, m, seed) for ds, m, ss in native_calls for d in ds for seed in ss)
        assert len(unit_calls) == 90
        for (design, model, seed), count in unit_calls.items():
            retried = model == 'full' and (design == 'd003' or (design == 'd002' and seed == seeds[-1]))
            assert count == (2 if retried else 1), 'A completed unit was replayed'
        saved = json.loads(status_path.read_text())
        report = json.loads((work / 'evaluation/scores.json').read_text())
        assert result['status'] == 'completed' and report['status'] == 'complete'
        assert len(saved['jobs']) == 90 and all(j['state'] == 'succeeded' for j in saved['jobs'].values())
        assert report['policy']['seeds'] == seeds and not report['missing_predictions']
        assert len(checkpoints[-1]) == 90
        retries = [b for b in saved['batches'].values() if b['attempt'] == 1]
        assert len(retries) == 6 and all(len(b['seeds']) == 1 for b in retries)
        name, planned = next(iter(saved['batches'].items()))
        bad = copy.deepcopy(planned['result'])
        bad['units']['d001']['completed'][-1] = bad['units']['d001']['completed'][0]
        for invalid in (bad, {**planned['result'], 'source_sha256': 'wrong'},
                        {**planned['result'], 'seeds': list(reversed(seeds))}):
            try:
                evaluation_batches.validate_receipt(invalid, planned, name, saved['batch_source_sha256'])
            except ValueError:
                pass
            else:
                raise AssertionError('Mismatched batch receipt accepted')
        # Old frozen policies still use their explicit commands and binder-first order.
        legacy_policy = copy.deepcopy(report['policy'])
        legacy_policy.pop('protenix_target_first')
        legacy_policy.pop('dockq_policy')
        legacy_policy.pop('target_copies')
        legacy_policy.pop('target_reference')
        legacy_policy['esmfold2'] = {'mode': 'exact', 'det': 1, 'num_loops': 20,
            'num_sampling_steps': 200, 'num_diffusion_samples': 1, 'msa_max_depth': 1024}
        legacy_policy['protenix'].update(mode='exact', det=1)
        grade.save(root / 'legacy-policy.json', legacy_policy)
        with redirect_stdout(io.StringIO()):
            grade.prepare_submission(work / 'submission', root / 'legacy-evaluation', root / 'legacy-policy.json',
                data / 'target/scoring_construct.fasta', data / 'target/msa/scoring_construct.a3m')
        legacy_input = root / 'legacy-evaluation/d001/input/protenix.json'
        assert json.loads(legacy_input.read_text())[0]['sequences'][0]['proteinChain']['sequence'] == grade.protein_chains(outputs / 'd001.cif')['A'][2]
        assert not (root / 'legacy-evaluation/d001/protenix-mapping.json').exists()
        legacy_command = grade.prediction_command(root / 'legacy-evaluation', 'd001', 'full', seeds[0], legacy_policy)
        assert '--det 1' in legacy_command and '--num_loops 20' in legacy_command and '--num_sampling_steps 200' in legacy_command
        with patch.object(grade, 'dockq', return_value=1.0), patch.object(grade, 'tm_score', return_value=1.0), redirect_stdout(io.StringIO()):
            for copies in (2, 3):
                assembly_control(root / f'assembly-{copies}', copies)
        equivalence(work / 'evaluation', root / 'comparison', {**recipe, 'seeds': seeds})
        print('Offline canonical evaluator passed: real preparation/batches/grading, immutable clock, '
              '90 units, partial fallback, interrupted registration/submission/collection, target-first '
              'mapping, oligomers and no duplicate inference. GPU and DockQ/TM-align intercepted.')


def equivalence(first, second, policy):
    from infra.checks.diagnostics.evaluation_batch_equivalence import compare
    shutil.copytree(first / 'd001', second / 'd001', ignore=shutil.ignore_patterns('normalized'))
    assert compare(first, second, 'd001', policy)['compared_units'] == 15
    changed = next((second / 'd001/fast' / str(policy['seeds'][0]) / 'native').rglob('*_pae.npz'))
    with np.load(changed) as saved:
        arrays = dict(saved)
    arrays['pae'][0, 1] = 1
    np.savez(changed, **arrays)
    try:
        compare(first, second, 'd001', policy)
    except ValueError as exc:
        assert 'PAE/token' in str(exc)
    else:
        raise AssertionError('Changed native PAE accepted')


def portable():
    """Real archives/files, intercepted S3/SSM/GPU identities; no live resources."""
    import sqlite3
    from botocore.exceptions import ClientError
    from infra.runtime.evaluation import request as req, transfer
    from infra.runtime import readiness, sandbox
    from infra.runtime.evaluation.worker import elapsed, remaining
    from infra.aws.evaluations import copy_artifact, stage_queue
    from infra.aws import lifecycle

    class S3:
        def __init__(self):
            self.objects = {}
        def get_object(self, Bucket, Key, Range=None, IfMatch=None):
            if (Bucket, Key) not in self.objects:
                raise ClientError({'Error': {'Code': 'NoSuchKey'}}, 'GetObject')
            data = self.objects[Bucket, Key]
            etag = req.sha(data)
            if IfMatch and IfMatch != etag:
                raise ClientError({'Error': {'Code': 'PreconditionFailed'}}, 'GetObject')
            headers = {'ContentLength': len(data)}
            if Range:
                start, end = map(int, Range.removeprefix('bytes=').split('-'))
                headers = {'ContentRange': f'bytes {start}-{end}/{len(data)}', 'ContentLength': end-start+1}
                data = data[start:end+1]
            return {'Body': io.BytesIO(data), 'ETag': etag, **headers}
        def head_object(self, Bucket, Key):
            data = self.objects[Bucket, Key]
            return {'ContentLength': len(data), 'ETag': req.sha(data)}
        def put_object(self, Bucket, Key, Body, IfNoneMatch=None, IfMatch=None):
            existing = self.objects.get((Bucket, Key))
            if ((IfNoneMatch and existing is not None)
                    or (IfMatch and (existing is None or req.sha(existing) != IfMatch))):
                raise ClientError({'Error': {'Code': 'PreconditionFailed'}}, 'PutObject')
            self.objects[Bucket, Key] = bytes(Body)
        def upload_fileobj(self, stream, bucket, key):
            self.objects[bucket, key] = stream.read()

    def rejected(fn):
        try:
            fn()
        except (ValueError, ClientError):
            return
        raise AssertionError('Unsafe portable evaluation was accepted')

    def archive(files, links=()):
        out = io.BytesIO()
        with tarfile.open(fileobj=out, mode='w:gz') as tar:
            for name, target, kind in links:
                info = tarfile.TarInfo(name)
                info.type, info.linkname = kind, target
                tar.addfile(info)
            for name, data in files.items():
                info = tarfile.TarInfo(name)
                info.size = len(data)
                tar.addfile(info, io.BytesIO(data))
        return out.getvalue()

    with tempfile.TemporaryDirectory(prefix='obd-portable-control-') as temporary:
        root = Path(temporary)
        project, worker = root / 'project', root / 'worker'
        project.mkdir(); worker.mkdir()
        plan = config.load_plan()
        policy = evaluation_policy(plan)
        sources = ['evaluation/control.py', 'infra/image/build/pins.json', 'infra/image/esmfold2_patch.py',
                   'infra/image/build/analysis.Dockerfile', 'pyproject.toml', '.open-binder-design/aws.json',
                   'targets/' + plan['target'] + '/scoring_construct.fasta',
                   'targets/' + plan['target'] + '/msa/scoring_construct.a3m']
        for name in sources:
            path = project / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text('labelled offline transport control')
        (project / '.open-binder-design/aws.json').write_text(json.dumps({'Bucket': 'destination', 'Region': 'offline'}))
        s3 = S3()
        submission = req.put(s3, 'origin', 'jobs/control', archive(
            {'outputs/binders.csv': b'labelled offline control'},
            [('outputs/binders-alias.csv', 'binders.csv', tarfile.SYMTYPE)]))
        with patch('infra.inputs.target.verify'):
            request = req.create(s3, 'origin', plan, submission, project, policy=policy,
                                 seeds=[0, 1, 2, 3, 4294967295])
            fresh = req.create(s3, 'origin', plan, submission, project, policy=policy)
            assert req.validate(fresh)['seeds'] == fresh['seeds']  # Real OS-backed private draw.
        ref = req.put(s3, 'origin', 'jobs/requests', req.encoded(request))
        assert req.validate(json.loads(req.read(s3, ref))) == request
        rejected(lambda: req.validate({**request, 'seeds': [0]*5}))
        rejected(lambda: req.validate({**request, 'policy': {**policy, 'num_designs': 1}}))
        first = req.claim(s3, 'origin', request, 'H100-owner')
        assert req.claim(s3, 'origin', request, 'H100-owner') == first
        rejected(lambda: req.claim(s3, 'origin', request, 'L40S-owner'))
        # Release is a conditional write after cleanup, never an expiring lease.
        old, etag = req.ownership(s3, 'origin', request)
        s3.put_object(Bucket='origin', Key=req.owner_key(request), Body=req.encoded({**old, 'owner': None}), IfMatch=etag)
        second = req.claim(s3, 'origin', request, 'L40S-owner')
        assert second['generation'] == 2
        staged = {r['sha256']: copy_artifact(s3, r, 'destination') for r in [request['inputs'], submission]}
        with sqlite3.connect(worker / 'state.sqlite') as db:
            db.execute('CREATE TABLE campaigns(thread TEXT)')
        hardware = {'scope': 'control-acquisition', 'gpu': 'GPU-control, NVIDIA L40S, control-driver', 'assets_sha256': 'a'*64}
        settings = dict(thread='portable-control', request=request, artifacts=staged)
        # Labelled file-alias controls, including forward references. No host
        # symlink is created; target/checkpoint archives retain strict rejection.
        aliases = [('outputs/absolute.cif', '/workspace/outputs/pose.cif', tarfile.SYMTYPE),
                   ('outputs/relative.cif', 'pose.cif', tarfile.SYMTYPE),
                   ('outputs/hard.cif', 'outputs/pose.cif', tarfile.LNKTYPE)]
        linked = req.put(s3, 'origin', 'jobs/link-control',
                         archive({'outputs/pose.cif': b'labelled pose bytes'}, aliases))
        destination = root / 'linked-outputs'
        assert len(transfer.extract(s3, linked, destination, {'outputs'}, submission_links=True)) == 3
        assert all((destination / name).read_bytes() == b'labelled pose bytes'
                   and not (destination / name).is_symlink() for name, _, _ in aliases)
        rejected(lambda: transfer.extract(s3, linked, root / 'strict-links', {'outputs'}))
        for target in ('/etc/passwd', '/workspace/../secret', '../../secret',
                       '/workspace/outputs/missing.cif', 'alias.cif'):
            bad_link = req.put(s3, 'origin', 'jobs/bad-link-control', archive({},
                [('outputs/alias.cif', target, tarfile.SYMTYPE)]))
            rejected(lambda: transfer.extract(s3, bad_link, root / 'unsafe-links',
                                              {'outputs'}, submission_links=True))
        with patch.object(transfer, 'ROOT', worker), patch.object(transfer, 'PROJECT', project), \
                patch.object(readiness, 'context', return_value=hardware), \
                patch.object(readiness, 'native_context', return_value={'control': True}):
            receipt = transfer.stage(settings, s3=s3)
            assert transfer.stage(settings, s3=s3) == receipt
            assert (worker / 'control/portable-control/evaluation-data').exists()
            assert (worker / 'workspaces/portable-control/submission/outputs/binders.csv').read_bytes() == b'labelled offline control'
            alias = worker / 'workspaces/portable-control/submission/outputs/binders-alias.csv'
            assert alias.read_bytes() == b'labelled offline control' and not alias.is_symlink()
            assert receipt['materialized_submission_links'] == {'outputs/binders-alias.csv': 'outputs/binders.csv'}
            # Staged request data and main's sealed audit mounts must coexist.
            original_read = Path.read_text
            def read(path, *args, **kwargs):
                return ('MemTotal: 67108864 kB' if str(path) == '/proc/meminfo'
                        else original_read(path, *args, **kwargs))
            with patch.object(sandbox, 'ROOT', worker), patch.object(Path, 'read_text', read):
                work = worker / 'workspaces/portable-control'
                for readonly in (False, True):
                    args = sandbox.common_args('portable-control', 'mount-control', readonly=readonly)
                    assert f'{work}:/workspace' + (':ro' if readonly else '') in args
                    assert f'{work}/evaluation-data:/data:ro' in args
                    assert ('--read-only' in args) == readonly
                assert '/opt/open-binder-design/data:/data:ro' in sandbox.common_args('design-control', 'mount-control')
            # Resume one verified complete unit, dropping old batches and incomplete outputs.
            files = {'evaluation/submission.json': req.encoded({'policy': {**policy, 'seeds': request['seeds']},
                      'csv_sha256': req.sha(b'labelled offline control'),
                      'target_sha256': req.sha(b'labelled offline transport control'),
                      'msa_sha256': req.sha(b'labelled offline transport control'),
                      'policy_sha256': req.sha(json.dumps({**policy, 'seeds': request['seeds']}).encode()),
                      'designs': [{'id': 'd001', 'valid': True}]}),
                     'evaluation/d001/fast/0/native/control.cif': b'labelled structure control',
                     'evaluation/d001/fast/0/native/control_pae.npz': b'labelled PAE transport control',
                     'evaluation/d001/fast/1/native/partial.cif': b'incomplete control',
                     'evaluation/batches/old/recipe.json': b'{}'}
            prior = req.put(s3, 'origin', 'jobs/checkpoint', archive(files))
            staged[prior['sha256']] = copy_artifact(s3, prior, 'destination')
            units = {'d001-fast-0': {'files': {k: req.sha(v) for k, v in files.items() if '/fast/0/native/' in k},
                                    'provenance': {'gpu': 'H100-control'}}}
            checkpoint = {'request_id': request['id'], 'quiesced': True, 'archive': prior, 'units': units,
                          'allocated_seconds': policy['evaluation_budget_seconds'], 'spent_seconds': 120}
            restore = {**settings, 'thread': 'portable-control-2', 'checkpoint': checkpoint}
            transfer.stage(restore, s3=s3)
            work = worker / 'workspaces/portable-control-2'
            assert transfer.unit_hashes(work, 'd001', 'fast', 0) == units['d001-fast-0']['files']
            assert not (work / 'evaluation/d001/fast/1').exists()
            assert not (work / 'evaluation/batches').exists()
            restored = json.loads((work / 'evaluation/submission.json').read_text())
            assert restored['policy_sha256'] == req.sha((work / 'evaluation-policy.json').read_bytes())
            assert restored['original_policy_sha256'] != restored['policy_sha256']
            bad = copy.deepcopy(checkpoint)
            bad['units']['d001-fast-0']['files']['evaluation/d001/fast/0/native/control.cif'] = '0'*64
            rejected(lambda: transfer.stage({**restore, 'thread': 'corrupt-control', 'checkpoint': bad}, s3=s3))
            rejected(lambda: transfer.stage({**settings, 'thread': 'cross-bucket-control', 'artifacts': {}}, s3=s3))
        allocated, available = remaining(request, checkpoint, 10)
        assert allocated == policy['evaluation_budget_seconds'] + 10 * policy['num_designs']
        assert available == allocated - 120
        assert elapsed({'previous_spent_seconds': 120, 'started_at': 1000}, 1300) == 420
        deferred = {k: v for k, v in plan.items() if k != 'evaluation_archival_reserve_seconds'}
        deferred['evaluation_mode'] = 'deferred'
        assert config.admission_seconds(deferred) == plan['design_budget_seconds'] + 2700
        assert config.admission_seconds({**deferred, 'evaluation_archival_reserve_seconds': 7200}) == plan['design_budget_seconds'] + 7200
        rejected(lambda: config.evaluation_options({**plan, 'evaluation_queue': [dict(target=plan['target'], request=ref)] * 2}))
        # A bounded native Automation loop, with independent readback per artifact.
        fixed = dict(id='control',thread='control',bucket='control',prefix='jobs/control',stack='stack',worker='worker',
                     controller='cpu',volume='vol',guard='guard')
        doc = lifecycle.document(fixed, 'role', evaluation_count=30, evaluation_only=True)
        assert len(json.dumps(doc).encode()) < 65536
        loop = next(s for s in doc['mainSteps'] if s['action'] == 'aws:loop')
        assert len(loop['inputs']['Iterators']) == 63
        assert loop['inputs']['Steps'][0]['timeoutSeconds'] == 600
        # Actual portable batch planner/controller: interrupted collection adopts
        # its saved job, then a fresh worker runs only the missing predictor units.
        seeds = request['seeds']
        state = {'policy': policy, 'seeds': seeds, 'designs': ['d001'],
                 'execution_mode': 'design_batches_v1', 'jobs': {}, 'batches': {}}
        status = root / 'portable-batches.json'
        submissions, committed = [], []
        fail_collection = [True]
        revision = req.sha((ROOT / 'evaluation/batch.py').read_bytes())
        def call(operation, **kw):
            assert operation == 'submit'
            submissions.append(kw['job_name'])
            return {'id': kw['job_name'], 'state': 'succeeded', 'exit_code': 0}
        def collect(backend, command, **kw):
            if fail_collection[0]:
                fail_collection[0] = False
                raise OSError('offline interruption after GPU completion')
            argv = shlex.split(command)
            name = argv[6]
            batch_state = active[0]['batches'][name]
            return json.dumps({'batch': name, 'source_sha256': revision,
                **batch.identity(batch_state['designs'], batch_state['model'], batch_state['seeds']),
                'units': {d: {'completed': batch_state['seeds'], 'missing': []} for d in batch_state['designs']}})
        backend = SimpleNamespace(call=call)
        active = [state]
        with patch.object(evaluation_transfer, 'upload'), patch.object(evaluation_transfer, 'execute', side_effect=collect), \
                patch.object(evaluation_batches.time, 'time', return_value=100):
            try:
                evaluation_batches.run(backend, state, status, 10000, lambda: False, committed.append)
            except OSError:
                pass
            assert len(submissions) == 1
            evaluation_batches.run(backend, state, status, 10000,
                                            lambda: bool(committed), committed.append)
            assert len(submissions) == 1 and len(state['jobs']) == 5
            resumed = {'policy': policy, 'seeds': seeds, 'designs': ['d001'], 'execution_mode': 'design_batches_v1',
                       'jobs': copy.deepcopy(state['jobs']), 'failure_counts': {}}
            active[0] = resumed
            evaluation_batches.run(backend, resumed, root / 'portable-resume.json', 10000,
                                            lambda: False, committed.append)
            assert len(submissions) == 3 and len(resumed['jobs']) == 15
            assert all(j['state'] == 'succeeded' for j in resumed['jobs'].values())
            exhausted = {**resumed, 'jobs': {}, 'failure_counts': {f'd001-{m}-{s}': 2 for m in policy['models'] for s in seeds}}
            assert list(evaluation_batches.plan_batches(exhausted, 0)) == []
        from infra.runtime.evaluation import worker as worker_runtime
        service = root / 'service'
        run = {'plan': plan, 'lifecycle': {'id': 'offline-worker', 'bucket': 'destination'},
               'evaluation_stop_at': 10000, 'design_result': {'status': 'completed'}, 'native_context': {'control': True}}
        entry = {'request': request, 'checkpoint': None}
        attempt = 'eval-' + req.sha(req.encoded(['offline-worker', request['id']]))[:24]
        state_path = service / 'evaluations' / attempt / 'status.json'
        queue_path = root / 'queue.json'
        clock, timing, actual_jobs, lost_final = [1000], [], [], [True]
        raw_archive = req.put(s3, 'destination', 'jobs/worker-control', archive({'evaluation/control.txt': b'control'}))
        scores = {'status': 'complete', 'predictions_complete': True, 'missing_predictions': [], 'designs': []}
        def worker_remote(run, journal, path, name, operation, value):
            if operation == 'stage':
                return {'hardware': hardware, 'native_context': {'control': True}}
            assert operation == 'snapshot'
            clock[0] += 10
            if name.endswith('-final') and lost_final[0]:
                lost_final[0] = False
                raise OSError('Offline interruption after finalization, before final checkpoint publication')
            saved = json.loads(state_path.read_text())
            return {'archive': raw_archive, 'quiesced': True,
                    'units': {key: {'files': {}} for key, job in saved['jobs'].items() if job['state'] == 'succeeded'}}
        def worker_call(operation, **kw):
            if operation == 'submit':
                actual_jobs.append(kw['job_name'])
                return {'id': kw['job_name'], 'state': 'succeeded', 'exit_code': 0}
            assert operation == 'finalize'
            return raw_archive
        def worker_execute(command, **kw):
            output = ''
            if command == 'cat /workspace/evaluation/submission.json':
                output = json.dumps({'policy': {**policy, 'seeds': request['seeds']},
                                     'designs': [{'id': 'd001', 'valid': True}]})
            elif command == 'cat /workspace/evaluation/scores.json':
                output = json.dumps(scores)
            elif '--collect' in command:
                name = shlex.split(command)[6]
                batch_state = json.loads(state_path.read_text())['batches'][name]
                output = json.dumps({'batch': name, 'source_sha256': revision,
                    **batch.identity(batch_state['designs'], batch_state['model'], batch_state['seeds']),
                    'units': {d: {'completed': batch_state['seeds'], 'missing': []} for d in batch_state['designs']}})
            return SimpleNamespace(exit_code=0, output=output)
        transport = SimpleNamespace(call=worker_call, execute=worker_execute,
            upload_files=lambda files: [SimpleNamespace(error=None) for _ in files],
            register=lambda timer: timing.append((timer.started_at, timer.budget_seconds)))
        with patch.object(worker_runtime, 'STATE_DIR', service), patch.object(worker_runtime, 'remote', side_effect=worker_remote), \
                patch.object(worker_runtime, 'configured_sandbox', return_value=transport), \
                patch.object(worker_runtime.time, 'time', side_effect=lambda: clock[0]):
            try:
                worker_runtime.run_entry(run, entry, {}, queue_path, s3, lambda: False)
            except OSError:
                pass
            before = json.loads(state_path.read_text())
            assert before['archive'] == raw_archive and len(actual_jobs) == 3
            clock[0] += 200
            result = worker_runtime.run_entry(run, entry, {}, queue_path, s3, lambda: False)
            final_checkpoint = json.loads(req.read(s3, result['checkpoint']))
            assert result['status'] == 'completed' and len(actual_jobs) == 3 and len(set(timing)) == 1
            assert final_checkpoint['spent_seconds'] == before['stopped_at'] - before['started_at']
            assert len(final_checkpoint['units']) == 15
            assert worker_runtime.run_entry(run, entry, {}, queue_path, s3, lambda: False) == result
            completed_state = json.loads(state_path.read_text())
            for field, replacement in [('request_id', 'changed'), ('seeds', list(reversed(request['seeds']))),
                                       ('policy', {**policy, 'num_designs': 1})]:
                state_path.write_bytes(req.encoded({**completed_state, field: replacement}))
                rejected(lambda: worker_runtime.run_entry(run, entry, {}, queue_path, s3, lambda: False))
            state_path.write_bytes(req.encoded(completed_state))
            # The next queued request can fail staging after a complete result.
            pending = {**request, 'campaign': 'pending-staging-control'}
            pending.pop('id')
            pending['id'] = req.sha(req.encoded(pending))
            pending_attempt = worker_runtime.evaluation_attempt(run['lifecycle']['id'], pending['id'])
            queue = service / 'evaluation-queues' / plan['thread'] / 'status.json'
            queue.parent.mkdir(parents=True)
            journal = {'status': 'running', 'results': {request['id']: result},
                       'commands': {pending_attempt + '-stage': {'id': 'failed-stage-control'}}}
            recovery_run = {**run, 'plan': {**plan, 'evaluation_queue': [{}]},
                            'evaluation_entries': [{'request': request}, {'request': pending}]}
            with patch.object(worker_runtime, 'remote', side_effect=worker_runtime.StagingCommandFailed('offline staging failure')):
                try:
                    worker_runtime.run_entry(recovery_run, {'request': pending}, journal, queue, s3, lambda: False)
                except worker_runtime.StagingCommandFailed:
                    pass
                else:
                    raise AssertionError('Staging failure did not reach the journal')
            failure = json.loads(queue.read_text())['staging_failure']
            restored = worker_runtime.staging_recovery_state(service, recovery_run, failure)
            assert restored == {'pending': [pending['id']],
                                'completed': {request['id']: req.sha(req.encoded(completed_state))}}
            rejected(lambda: worker_runtime.staging_recovery_state(
                service, recovery_run, {**failure, 'command_id': 'another-command'}))
            state_path.write_bytes(req.encoded({**completed_state, 'result': None}))
            rejected(lambda: worker_runtime.staging_recovery_state(service, recovery_run, failure))
            state_path.write_bytes(req.encoded(completed_state))
            started = service / 'evaluations' / pending_attempt / 'status.json'
            started.write_bytes(req.encoded({'request_id': pending['id'], 'started_at': 1000}))
            rejected(lambda: worker_runtime.staging_recovery_state(service, recovery_run, failure))
            started.unlink()
            # If grading timed out, a finalized attempt must still publish its
            # checkpoint after interruption, without executing in a fenced sandbox.
            before.pop('scores')
            state_path.write_bytes(req.encoded(before))
            with patch.object(transport, 'execute', side_effect=AssertionError('Finalized sandbox cannot execute')):
                ungraded = worker_runtime.run_entry(run, entry, {}, queue_path, s3, lambda: False)
            assert ungraded['status'] == 'incomplete' and len(actual_jobs) == 3
        from infra.aws import evaluations as operator
        legacy = operator.import_checkpoint(s3, request, {'status': 'incomplete', 'archive': {**prior, 'finalized_at': 700},
            'started_at': 100, 'budget_seconds': policy['evaluation_budget_seconds'],
            'jobs': {'d001-fast-0': {'state': 'succeeded'}, 'd001-full-0': {'state': 'failed'}}})
        assert legacy['units']['d001-fast-0']['files'] == units['d001-fast-0']['files']
        assert legacy['spent_seconds'] == 600 and legacy['failure_counts']['d001-full-0'] == 2
        queue = []
        for target in ['trem2', 'bhrf1', 'vegfa', 'egfr', 'tnfa']:
            control_request = {**request, 'target': target, 'provenance': {'purpose': 'labelled offline queue ordering control'}}
            control_request.pop('id')
            control_request['id'] = req.sha(req.encoded(control_request))
            control_ref = req.put(s3, 'origin', 'jobs/queue-controls', req.encoded(control_request))
            queue.append({'target': target, 'request': control_ref})
        queued = {'plan': {**plan, 'evaluation_queue': queue}, 'plan_sha256': 'a'*64}
        with patch.object(operator, 'ROOT', project):
            stage_queue(queued, s3, 'destination', lambda value: None)
        assert [e['request']['target'] for e in queued['evaluation_entries']] == [item['target'] for item in queue]
        assert [e['request_ref'] for e in queued['evaluation_entries']] == [item['request'] for item in queue]
        before = copy.deepcopy(queued)
        with patch.object(operator, 'ROOT', project):
            stage_queue(queued, s3, 'destination', lambda value: None)
        assert queued == before
        never_acquired = copy.deepcopy(queued)
        never_acquired.update(phase='waiting', attempts=[])
        never_acquired['evaluation_entries'][0].pop('claim')  # Lost conditional-write reply.
        never_acquired['evaluation_entries'].append({'request': request, 'request_ref': ref,
            'owner': 'different-configuring-owner', 'checkpoint_ref': None})  # Conflicting claim.
        release_dir = root / 'never-acquired'
        release_dir.mkdir()
        (release_dir / 'shakeout.json').write_bytes(req.encoded(never_acquired))
        with patch.object(operator.boto3, 'client', return_value=s3), redirect_stdout(io.StringIO()):
            operator.reconcile(release_dir)
        assert all(req.ownership(s3, 'origin', e['request'])[0]['owner'] is None for e in queued['evaluation_entries'])
        assert req.ownership(s3, 'origin', request)[0]['owner'] == 'L40S-owner'
        # Execute the actual independent verifier with tiny labelled S3 objects.
        from infra.runtime import finish
        local_request = copy_artifact(s3, ref, 'destination')
        entry = {'request': request, 'local_request_ref': local_request}
        summary = {'status': 'finished', 'results': {request['id']: result}, 'archive': raw_archive}
        final = dict(plan={**plan, 'evaluation_queue': [{'request': ref}]}, lifecycle={'id': 'portable-control'},
            portable_evaluation=True, finish_mode='evaluations', evaluation_entries=[entry], evaluation_result=summary,
            evaluation_inputs_archive=local_request, evaluation_archives=[local_request, raw_archive, raw_archive, raw_archive],
            workspace_archive=raw_archive, controller_archive=raw_archive)
        final['verified_archives'] = [*final['evaluation_archives'], raw_archive, raw_archive]
        s3.objects['destination', 'jobs/finish.json'] = req.encoded(final)
        event = {'bucket': 'destination', 'manifest': 'jobs/finish.json', 'id': 'portable-control', 'thread': plan['thread']}
        with patch.object(finish.boto3, 'client', return_value=s3):
            for index in range(6):
                assert finish.verify({**event, 'archive_index': str(index)}, None)['mode'] == 'evaluations'
            wrong = copy.deepcopy(final_checkpoint)
            wrong['request_id'] = '0'*64
            bad_ref = req.put(s3, 'destination', 'jobs/wrong-checkpoint', req.encoded(wrong))
            final['evaluation_result']['results'][request['id']]['checkpoint'] = bad_ref
            s3.objects['destination', 'jobs/finish.json'] = req.encoded(final)
            rejected(lambda: finish.verify({**event, 'archive_index': 0}, None))
        # Actual design-to-deferred transition, then independent handoff verification.
        from infra import run as lifecycle_runner
        from infra.aws import campaign
        source_archive = req.put(s3, 'destination', 'jobs/source-control', b'labelled source archive control')
        deferred_request = {**request, 'inputs': staged[request['inputs']['sha256']],
            'submission': {**staged[submission['sha256']], 'finalized_at': 1000000},
            'provenance': {'source_archive': source_archive}}
        deferred_request.pop('id')
        deferred_request['id'] = req.sha(req.encoded(deferred_request))
        deferred_ref = req.put(s3, 'destination', 'jobs/deferred-control', req.encoded(deferred_request))
        design_result = {'status': 'completed', 'archive': deferred_request['submission']}
        deferred_plan = {**plan, 'evaluation_mode': 'deferred'}
        state = {'phase': 'search', 'portable_evaluation': True, 'plan': deferred_plan,
                 'lifecycle': {'id': 'portable-control'}}
        def controller_json(path, *args):
            return design_result if path.startswith('supervisors/') else {
                'started_at': 1000000 - plan['design_budget_seconds'], 'budget_seconds': plan['design_budget_seconds']}
        with patch.object(lifecycle_runner, 'plan', deferred_plan, create=True), \
                patch.object(lifecycle_runner, 'save'), patch.object(lifecycle_runner, 'controller_json', side_effect=controller_json), \
                patch.object(lifecycle_runner.time, 'time', return_value=1000000), \
                patch.object(campaign, 'state', {'outputs': {'InstanceId': 'worker'}, 'deadline': '2099-01-01T00:00:00'}, create=True), \
                patch.object(campaign, 'base', {'ControllerInstanceId': 'cpu', 'Bucket': 'destination'}, create=True), \
                patch.object(campaign.infra, 'aws', return_value=s3), \
                patch.object(worker_runtime, 'freeze', return_value=(deferred_ref, deferred_request)), \
                patch.object(lifecycle_runner, 'start_evaluation_queue') as start:
            lifecycle_runner.advance(state)
            assert state['phase'] == 'cleanup' and state['evaluation_result']['status'] == 'pending' and not start.called
        state.update(finish_mode='deferred', workspace_archive=raw_archive, controller_archive=raw_archive,
            verified_archives=[design_result['archive'], deferred_ref, raw_archive, raw_archive])
        s3.objects['destination', 'jobs/finish.json'] = req.encoded(state)
        with patch.object(finish.boto3, 'client', return_value=s3):
            for index in range(7):  # Remaining immediate-evaluation slots safely no-op.
                assert finish.verify({**event, 'archive_index': str(index)}, None)['mode'] == 'deferred'
    print('Offline portable evaluation passed: immutable inputs/seeds, conditional ownership, cross-bucket staging, '
          'H100-to-L40S checkpoint restoration controls, corruption rejection, budgets and bounded finalizer document. '
          'S3/hardware intercepted; no GPU numerics or live AWS validation.')


if __name__ == '__main__':
    portable()
    check()
