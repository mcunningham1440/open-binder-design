"""Copy an explicit runtime payload onto a clean snapshot volume on the CPU builder.

Builder state stays on its source disk. Historical results are archived separately;
Docker stores, build contexts, caches and old validation never enter the payload.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import tarfile
import tempfile

FIXTURES = {
    'w4_public_slice.json': 'upstream/esmfold2/opt/forward/fast_inference/tests/w4_public_slice.json',
    'target.a3m': 'upstream/protenix_v2/opt/forward/flashpairformer/public_inputs/ssmsa/barnase/non_pairing.a3m',
    'p199.json': 'upstream/protenix_v2/opt/forward/flashpairformer/public_inputs/p199.json',
}


def sha256(path):
    result = hashlib.sha256()
    with path.open('rb') as stream:
        for chunk in iter(lambda: stream.read(8 * 1024**2), b''):
            result.update(chunk)
    return result.hexdigest()


def populate(source, destination, spec):
    source, destination = source.resolve(), destination.resolve()
    if source == destination or destination.is_relative_to(source) or source.is_relative_to(destination):
        raise ValueError('Runtime payload requires a separate volume')
    destination.mkdir(parents=True, exist_ok=True)
    allowed = {'lost+found', 'images', 'weights', 'suite', 'literature', 'runtime-fixtures',
               'runtime-assets.json', 'suite-assets.sha256'}
    if any(p.name not in allowed for p in destination.iterdir()):
        raise ValueError('Runtime volume contains unrelated files')
    def copy_verified(original, target):
        result = shutil.copy2(original, target)
        if sha256(Path(original)) != sha256(Path(target)):
            raise ValueError('Runtime copy digest mismatch: ' + str(original))
        return result

    for name in ('weights', 'literature'):
        shutil.copytree(source / name, destination / name, symlinks=True, dirs_exist_ok=True, copy_function=copy_verified,
                        ignore=shutil.ignore_patterns('*.part', '*.tmp', '__pycache__', '.locks'))
    images = ['esmfold2', 'protenix', 'suite-analysis', *['suite-' + name for name in spec['models']]]
    (destination / 'images').mkdir(exist_ok=True)
    for name in images:
        for suffix in ('.tar', '.image-id'):
            copy_verified(source / 'images' / (name + suffix), destination / 'images' / (name + suffix))
    (destination / 'suite').mkdir(exist_ok=True)
    for name in spec['models']:
        state = json.loads((source / 'suite' / (name + '.json')).read_text())
        if not state.get('prepared') or state.get('weights') != 'passed':
            raise ValueError('Incomplete prepared model: ' + name)
        state = {key: state[key] for key in ('model', 'image', 'image_id', 'build', 'weights', 'prepared', 'stack')
                 if key in state}
        state['gpu_validation'] = 'not_run'
        (destination / 'suite' / (name + '.json')).write_text(json.dumps(state, indent=2) + '\n')
    (destination / 'runtime-fixtures').mkdir(exist_ok=True)
    for name, relative in FIXTURES.items():
        original = source / 'runtime-fixtures' / name
        copy_verified(original if original.exists() else source / relative, destination / 'runtime-fixtures' / name)
    (destination / 'runtime-assets.json').write_text(json.dumps({'schema': 1, 'suite': spec,
        'contents': 'Runtime images, weights, preparation identities, literature and small check inputs only'},
        indent=2) + '\n')
    rows, links = [], {}
    for path in sorted(destination.rglob('*')):
        relative = path.relative_to(destination).as_posix()
        if path.is_symlink():
            link = Path(os.readlink(path))
            if link.is_absolute() and link.is_relative_to(source):
                # HF and other caches can contain absolute in-tree links from the builder.
                target = destination / link.relative_to(source)
                path.unlink(); path.symlink_to(os.path.relpath(target, path.parent))
            if not path.resolve().is_relative_to(destination) or not path.exists():
                raise ValueError('Runtime symlink escapes payload or is broken: ' + relative)
            links[relative] = os.readlink(path)
    (destination / 'suite/symlinks.json').write_text(json.dumps(links, sort_keys=True, indent=2) + '\n')
    for path in sorted(destination.rglob('*')):
        if path.is_file() and not path.is_symlink() and path.name != 'suite-assets.sha256':
            rows.append(sha256(path) + '  ' + path.relative_to(destination).as_posix())
    (destination / 'suite-assets.sha256').write_text('\n'.join(rows) + '\n')
    return {'manifest_sha256': sha256(destination / 'suite-assets.sha256'), 'files': len(rows)}


def archive_history(source, bucket, prefix):
    import boto3
    s3 = boto3.client('s3')
    with tempfile.TemporaryDirectory(prefix='runtime-history-') as temporary:
        path = Path(temporary) / 'history.tar.gz'
        with tarfile.open(path, 'w:gz', dereference=False) as archive:
            for name in ('suite', 'logs', 'runs', 'output', 'build'):
                if (source / name).exists():
                    archive.add(source / name, arcname=name)
        digest = sha256(path)
        key = prefix + '/' + digest + '.tar.gz'
        s3.upload_file(str(path), bucket, key)
        restored = hashlib.sha256()
        with s3.get_object(Bucket=bucket, Key=key)['Body'] as stream:
            for chunk in iter(lambda: stream.read(8 * 1024**2), b''):
                restored.update(chunk)
        if restored.hexdigest() != digest:
            raise ValueError('Preparation history archive readback mismatch')
    return {'artifact': 's3://' + bucket + '/' + key, 'sha256': digest, 'verified': True}


if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--source', type=Path, default=Path('/opt/open-binder-design-models'))
    p.add_argument('--destination', type=Path, required=True)
    p.add_argument('--bucket', required=True)
    p.add_argument('--history-prefix', required=True)
    a = p.parse_args()
    history = archive_history(a.source, a.bucket, a.history_prefix)
    spec = json.loads(Path('infra/image/build/suite.json').read_text())
    print(json.dumps({**populate(a.source, a.destination, spec), 'history': history}))
