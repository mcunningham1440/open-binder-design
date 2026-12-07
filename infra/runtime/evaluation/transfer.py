"""Worker-side staging of verified evaluation inputs; no archived code is executed."""
import argparse
import base64
import hashlib
import json
from pathlib import Path, PurePosixPath
import posixpath
import shutil
import shlex
import sqlite3
import subprocess
import tarfile
import tempfile

import boto3

from infra.runtime.evaluation import request as requests

ROOT = Path('/opt/open-binder-design-models/campaigns')
PROJECT = Path('/opt/open-binder-design/project')


def execute(backend, command, timeout=180):
    result = backend.execute(command, timeout=timeout)
    if result.exit_code:
        raise RuntimeError(result.output[-3000:])
    return result.output


def upload(backend, path, data):
    if len(data) <= 1024 * 1024:
        error = backend.upload_files([(path, data)])[0].error
        if error:
            raise RuntimeError(error)
        return
    parts = []
    for index, offset in enumerate(range(0, len(data), 1024 * 1024)):
        part = '/workspace/transfer/' + hashlib.sha256(data).hexdigest() + f'-{index:04d}'
        upload(backend, part, data[offset:offset + 1024 * 1024])
        parts.append(part)
    execute(backend, 'mkdir -p ' + shlex.quote(str(PurePosixPath(path).parent)) + '\ncat ' + shlex.join(parts) + ' > ' + shlex.quote(path))



def extract(s3, ref, destination, allowed, *, submission_links=False):
    bucket, key = requests.location(ref)
    with tempfile.TemporaryFile() as stream:
        digest = hashlib.sha256()
        with s3.get_object(Bucket=bucket, Key=key)['Body'] as body:
            for chunk in iter(lambda: body.read(8 * 1024**2), b''):
                stream.write(chunk)
                digest.update(chunk)
        if digest.hexdigest() != ref['sha256']:
            raise ValueError('Restore archive checksum mismatch')
        stream.seek(0)
        seen, links, regular, total = set(), {}, set(), 0
        with tarfile.open(fileobj=stream, mode='r:gz') as tar:
            for item in tar:
                name = PurePosixPath(item.name)
                if name.is_absolute() or '..' in name.parts:
                    raise ValueError('Unsafe evaluation archive path')
                if not name.parts or name.parts[0] not in allowed or item.isdir():
                    continue
                if str(name) in seen or not (item.isfile() or
                        (submission_links and (item.issym() or item.islnk()))):
                    raise ValueError('Evaluation archive contains links, special files or duplicates')
                seen.add(str(name))
                if not item.isfile():
                    target = item.linkname
                    if target.startswith('/workspace/'):
                        target = target[len('/workspace/'):]
                    elif target.startswith('/'):
                        raise ValueError('Submission link escapes the archived workspace')
                    elif item.issym():
                        target = posixpath.join(str(name.parent), target)
                    target = PurePosixPath(posixpath.normpath(target))
                    if (target.is_absolute() or '..' in target.parts or not target.parts
                            or target.parts[0] not in allowed or len(seen) > 200000):
                        raise ValueError('Submission link escapes the archived outputs')
                    links[str(name)] = str(target)
                    continue
                total += item.size
                if total > 100 * 1024**3 or len(seen) > 200000:
                    raise ValueError('Evaluation archive exceeds restore limits')
                target = destination / str(name)
                target.parent.mkdir(parents=True, exist_ok=True)
                with tar.extractfile(item) as source, target.open('wb') as output:
                    shutil.copyfileobj(source, output)
                regular.add(str(name))
        # Never create filesystem links or follow paths from the host. Resolve
        # only file aliases whose bytes are present in this verified archive.
        for name, target in links.items():
            visited = {name}
            while target in links:
                if target in visited or len(visited) >= 100:
                    raise ValueError('Cyclic or excessive submission file-link chain')
                visited.add(target)
                target = links[target]
            if target not in regular:
                raise ValueError('Submission link has no archived regular-file target: ' + name)
            source = destination / target
            total += source.stat().st_size
            if total > 100 * 1024**3:
                raise ValueError('Evaluation archive exceeds restore limits')
            output = destination / name
            output.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, output)
        return links


def unit_hashes(root, design, model, seed):
    folder = root / 'evaluation' / design / model / str(seed) / 'native'
    paes = list(folder.rglob('*full_data_sample_*.json' if model == 'protenix' else '*_pae.npz'))
    if len(paes) != 1 or len(list(folder.rglob('*.cif'))) != 1:
        raise ValueError('Incomplete native prediction unit')
    return {str(p.relative_to(root)): requests.sha(p.read_bytes()) for p in sorted(folder.rglob('*')) if p.is_file()}


def stage(settings, *, s3=None):
    from infra.runtime.sandbox import identifier
    from infra.runtime.readiness import context, native_context
    request = requests.validate(settings['request'])
    thread = identifier(settings['thread'])
    if request['science'] != requests.science(PROJECT):
        raise ValueError('Frozen scientific code/pins differ from installed evaluator')
    native = native_context(request)
    if request.get('runtime') and request['runtime'] != {k: native[k] for k in ('images', 'weights_sha256')}:
        raise ValueError('Evaluator image or weight identity changed; use an explicit reviewed import override')
    base = json.loads((PROJECT / '.open-binder-design/aws.json').read_text())
    s3 = s3 or boto3.client('s3', region_name=base['Region'])
    def local(ref):
        staged = settings.get('artifacts', {}).get(ref['sha256'], ref)
        if staged['sha256'] != ref['sha256']:
            raise ValueError('Staging must preserve artifact bytes')
        return staged
    refs = [local(request['inputs']), local(request['submission'])]
    checkpoint = settings.get('checkpoint')
    if checkpoint:
        if checkpoint['request_id'] != request['id'] or not checkpoint.get('quiesced'):
            raise ValueError('Checkpoint is not quiesced or belongs to another evaluation')
        refs.append(local(checkpoint['archive']))
    if any(requests.location(ref)[0] != base['Bucket'] for ref in refs):
        raise ValueError('Operator must stage evaluation artifacts into this deployment bucket')
    control = ROOT / 'control' / thread
    receipt = control / 'evaluation-stage.json'
    identity = requests.sha(requests.encoded(settings))
    if receipt.exists():
        saved = json.loads(receipt.read_text())
        if saved['identity'] != identity:
            raise ValueError('Immutable evaluation workspace changed')
        return saved
    with sqlite3.connect(ROOT / 'state.sqlite') as db:
        if db.execute('SELECT 1 FROM campaigns WHERE thread=?', (thread,)).fetchone():
            raise ValueError('Cannot restore into a registered sandbox')
    work = ROOT / 'workspaces' / thread
    work.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=work.parent, prefix='evaluation-restore-') as temp:
        staged = Path(temp)
        data = staged / 'evaluation-data'
        data.mkdir()
        extract(s3, local(request['inputs']), data, {'target'})
        materialized = extract(s3, local(request['submission']), staged / 'submission',
                               {'outputs'}, submission_links=True)
        if not (staged / 'submission/outputs/binders.csv').is_file():
            raise ValueError('Frozen submission has no binders.csv')
        if checkpoint and checkpoint.get('prepared', True):
            extract(s3, local(checkpoint['archive']), staged, {'evaluation'})
            prepared = json.loads((staged / 'evaluation/submission.json').read_text())
            if prepared['policy'] != {**request['policy'], 'seeds': request['seeds']}:
                raise ValueError('Checkpoint policy/seeds changed')
            for field, source in [('csv_sha256', staged / 'submission/outputs/binders.csv'),
                                  ('target_sha256', data / 'target/scoring_construct.fasta'),
                                  ('msa_sha256', data / 'target/msa/scoring_construct.a3m')]:
                if prepared[field] != requests.sha(source.read_bytes()):
                    raise ValueError('Checkpoint submission/target inputs changed')
            # Legacy policy files used different JSON whitespace/key order.
            # Values are verified above; retain the original hash as provenance
            # while binding this restored copy to its canonical policy bytes.
            prepared.setdefault('original_policy_sha256', prepared['policy_sha256'])
            prepared['policy_sha256'] = requests.sha(requests.encoded(prepared['policy']))
            (staged / 'evaluation/submission.json').write_bytes(requests.encoded(prepared))
            for key, unit in checkpoint['units'].items():
                design, model, seed = key.split('-')
                if unit_hashes(staged, design, model, int(seed)) != unit['files']:
                    raise ValueError('Completed prediction artifact changed: ' + key)
            # Keep historical batch files in the prior archive. Only verified
            # completed units enter this attempt; interrupted outputs are retried.
            for folder in list((staged / 'evaluation').rglob('batches')):
                if folder.is_dir():
                    shutil.rmtree(folder)
            for design in prepared['designs']:
                for model in request['policy']['models']:
                    for seed in request['seeds']:
                        if f"{design['id']}-{model}-{seed}" not in checkpoint['units']:
                            shutil.rmtree(staged / 'evaluation' / design['id'] / model / str(seed), ignore_errors=True)
            (staged / 'evaluation/scores.json').unlink(missing_ok=True)
        (staged / 'evaluation-policy.json').write_bytes(requests.encoded({**request['policy'], 'seeds': request['seeds']}))
        if work.exists():
            shutil.rmtree(work)  # Unregistered staging only; interrupted restore is replayable.
        shutil.copytree(staged, work)
    control.mkdir(parents=True, exist_ok=True)
    (control / 'evaluation-data').touch()
    result = dict(identity=identity, hardware=context(), native_context=native,
                  request_id=request['id'], materialized_submission_links=materialized)
    temporary = receipt.with_suffix('.tmp')
    temporary.write_bytes(requests.encoded(result))
    temporary.replace(receipt)
    return result


def inventory(thread):
    """Called after jobs stop, before finalizing the workspace."""
    from infra.runtime.sandbox import identifier
    work = ROOT / 'workspaces' / identifier(thread)
    prepared = json.loads((work / 'evaluation/submission.json').read_text())
    units = {}
    for design in prepared['designs']:
        if not design['valid']:
            continue
        for model in prepared['policy']['models']:
            for seed in prepared['policy']['seeds']:
                try:
                    files = unit_hashes(work, design['id'], model, seed)
                except ValueError:
                    continue
                units[f"{design['id']}-{model}-{seed}"] = {'files': files}
    return units


def snapshot(thread):
    from infra.runtime.archive import compressed_tar
    from infra.runtime.sandbox import identifier
    thread = identifier(thread)
    with sqlite3.connect(ROOT / 'state.sqlite') as db:
        if db.execute("SELECT 1 FROM jobs WHERE thread=? AND state IN ('queued','running','cancelling')", (thread,)).fetchone():
            raise ValueError('Checkpoint requires confirmed GPU quiescence')
    work = ROOT / 'workspaces' / thread
    # A killed controller may not have routed the last completed native seeds.
    # Collect using pinned scientific code in the CPU image, never archive code.
    for recipe_path in sorted((work / 'evaluation').glob('batches/*/recipe.json')):
        if (recipe_path.parent / 'result.json').exists():
            continue
        recipe = json.loads(recipe_path.read_text())
        args = ['docker', 'run', '--rm', '--runtime', 'runc', '--network', 'none', '--cap-drop', 'ALL',
                '--security-opt', 'no-new-privileges', '--memory', '4g', '--memory-swap', '4g', '--cpus', '2',
                '-v', str(work) + ':/workspace', '-v', str(PROJECT / 'evaluation') + ':/opt/evaluation:ro',
                '-e', 'PYTHONPATH=/opt', 'open-binder-design-analysis:pinned', 'python', '-m', 'evaluation.batch',
                '/workspace/evaluation', ','.join(recipe['designs']), recipe['model'], recipe_path.parent.name,
                ','.join(map(str, recipe['seeds'])), '/workspace/evaluation-policy.json',
                '--design-batch', '--collect', '--exit-code', '124']
        subprocess.run(args, check=True, capture_output=True, timeout=180)
    units = inventory(thread)
    # The controller calls this only between serialized batches. The old archive
    # stays immutable; native batch duplicates are unnecessary for continuation.
    with tempfile.TemporaryDirectory(dir=ROOT) as temp:
        path = Path(temp) / 'checkpoint.tar.gz'
        compressed_tar(path, ['--exclude=batches', '-C', str(work), 'evaluation'], verify=True)
        digest = hashlib.sha256()
        with path.open('rb') as stream:
            for chunk in iter(lambda: stream.read(8 * 1024**2), b''):
                digest.update(chunk)
        base = json.loads((PROJECT / '.open-binder-design/aws.json').read_text())
        s3 = boto3.client('s3', region_name=base['Region'])
        key = f'jobs/evaluation-checkpoints/{thread}/{digest.hexdigest()}.tar.gz'
        s3.upload_file(str(path), base['Bucket'], key)
        archive = {'artifact': f's3://{base["Bucket"]}/{key}', 'sha256': digest.hexdigest()}
        # Verify by streaming; no large checkpoint is loaded into controller RAM.
        checked = hashlib.sha256()
        with s3.get_object(Bucket=base['Bucket'], Key=key)['Body'] as body:
            for chunk in iter(lambda: body.read(8 * 1024**2), b''):
                checked.update(chunk)
        if checked.hexdigest() != archive['sha256']:
            raise ValueError('Checkpoint readback failed')
    return {'units': units, 'archive': archive, 'quiesced': True}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('operation', choices=['stage', 'inventory', 'snapshot'])
    parser.add_argument('value')
    parser.add_argument('--result-key')
    args = parser.parse_args()
    if args.operation == 'stage':
        settings = json.loads(base64.b64decode(args.value))
        if 'settings_ref' in settings:
            base = json.loads((PROJECT / '.open-binder-design/aws.json').read_text())
            if requests.location(settings['settings_ref'])[0] != base['Bucket']:
                raise ValueError('Stage settings must belong to this deployment')
            settings = json.loads(requests.read(boto3.client('s3', region_name=base['Region']), settings['settings_ref']))
        result = stage(settings)
    else:
        result = snapshot(args.value) if args.operation == 'snapshot' else inventory(args.value)
    if args.result_key:
        if not args.result_key.startswith('jobs/campaign-lifecycle/'):
            raise ValueError('Unexpected command result prefix')
        base = json.loads((PROJECT / '.open-binder-design/aws.json').read_text())
        result = requests.put(boto3.client('s3', region_name=base['Region']), base['Bucket'],
                              args.result_key, requests.encoded(result))
    print(json.dumps(result, sort_keys=True))
