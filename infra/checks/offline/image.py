"""Offline CPU image preparation, lean payload, snapshot and restore integration."""
from contextlib import redirect_stdout
import hashlib
import io
import json
import os
from pathlib import Path
import runpy
import subprocess
import tempfile
from types import SimpleNamespace
from unittest.mock import patch

from infra.aws import campaign
from infra.checks.fixtures import stage as stage_fixtures
from infra.image.snapshot import preserve, runtime_assets
from infra.inputs.config import ROOT as PROJECT


def rejected(action):
    try:
        action()
    except (ValueError, FileNotFoundError):
        return
    raise AssertionError('Invalid readiness evidence was accepted')


def preparation_manifest(folder):
    """Execute the builder manifest on real files, intercepting Git/Docker reads."""
    root = folder / 'prepared'
    data = b'CPU preparation control'
    digest = hashlib.sha256(data).hexdigest()
    pins = {'upstream': {'commit': 'offline-source'}, 'esmfold2': {'control/model': {
        'snapshot_commit': 'offline-weights',
        'files': {'model.bin': {'sha256': digest, 'size_bytes': len(data)}}}},
        'protenix_v2': {'checkpoint': {'file': 'checkpoint/model.pt', 'sha256': digest, 'bytes': len(data)},
                        'data_caches': {'common/cache': {'sha256': digest, 'bytes': len(data)}}}}
    weight = 'weights/esmfold2/hub/models--control--model/snapshots/offline-weights/model.bin'
    reference = 'weights/esmfold2/hub/models--control--model/refs/main'
    files = {weight: data, reference: b'offline-weights',
        'weights/protenix/checkpoint/model.pt': data, 'weights/protenix/common/cache': data,
        'build/pins.json': json.dumps(pins).encode(), 'logs/protenix-source.txt': b'offline control',
        'logs/fast-smoke.exit': b'obsolete nonnumeric smoke result'}
    for directory in ('inputs', 'output', 'build', 'images', 'jit', 'logs'):
        files[directory + '/historical'] = b'excluded historical control'
    for name, content in files.items():
        path = root / name; path.parent.mkdir(parents=True, exist_ok=True); path.write_bytes(content)
    revision, label = ['offline-source'], ['offline-source']

    def output(args, **kw):
        if args[0] == 'git':
            assert args == ['git', '-C', str(root / 'upstream'), 'rev-parse', 'HEAD']
            return revision[0]
        assert args[:3] == ['docker', 'image', 'inspect']
        return json.dumps([{'RepoTags': [name], 'Id': 'offline-' + name,
                           'Config': {'Labels': {'open-binder-design.upstream': label[0]}}} for name in args[3:]])

    def clean_source(args, **kw):
        assert args == ['git', '-C', str(root / 'upstream'), 'diff', '--exit-code', 'HEAD']
        return SimpleNamespace(returncode=0)

    def execute():
        with patch('pathlib.Path', side_effect=lambda value: root if value == '/opt/open-binder-design-models' else Path(value)), \
                patch.object(subprocess, 'check_output', side_effect=output), \
                patch.object(subprocess, 'run', side_effect=clean_source), redirect_stdout(io.StringIO()):
            runpy.run_module('infra.image.snapshot.manifest', run_name='__main__')

    execute()
    report = json.loads((root / 'manifest.json').read_text())
    assert report['scope'] == 'cpu_preparation' and report['esmfold2_files_verified'] == 1
    assert report['protenix_checkpoint_verified'] and len(report['image_ids']) == 2
    assert not {'complete', 'smoke_exit_codes'} & report.keys()
    names = {row.split('  ', 1)[1] for row in (root / 'manifest.sha256').read_text().splitlines()}
    assert names == {weight, reference, 'weights/protenix/checkpoint/model.pt',
                     'weights/protenix/common/cache', 'build/pins.json', 'manifest.json'}
    for failure in ('weight', 'source', 'image'):
        (root / weight).write_bytes(b'x' * len(data) if failure == 'weight' else data)
        revision[0] = 'changed' if failure == 'source' else 'offline-source'
        label[0] = 'changed' if failure == 'image' else 'offline-source'
        try:
            execute()
        except AssertionError:
            pass
        else:
            raise AssertionError('Changed preparation input was accepted: ' + failure)
    print('Offline preparation manifest: pinned asset hashes/source/image checks retained; stale smoke logs and historical files excluded; no GPU-completion claim.')


def payload(folder):
    source, target = folder / 'builder', folder / 'runtime'
    for name in ['suite', 'weights', 'images', 'literature', 'docker', 'build', 'suite/validation/old']:
        (source / name).mkdir(parents=True, exist_ok=True)
    spec = {'models': {'control': {}}, 'upstream_commit': 'offline-control'}
    (source / 'suite/control.json').write_text(json.dumps({'model': 'control', 'image_id': 'offline',
        'image': 'offline', 'build': 'passed', 'prepared': True, 'weights': 'passed',
        'gpu_validation': 'passed', 'validation_evidence': 'old-host'}))
    (source / 'suite/validation/old/large-result').write_text('historical result')
    (source / 'docker/build-cache').write_text('builder cache')
    (source / 'weights/blob').write_text('weights control')
    (source / 'weights/link').symlink_to('blob')
    (source / 'literature/INDEX.md').write_text('offline literature control')
    for name in ('esmfold2', 'protenix', 'suite-analysis', 'suite-control'):
        for suffix in ('.tar', '.image-id'):
            (source / 'images' / (name + suffix)).write_text('offline export control')
    sample = [{'sequences': [{}, {}]}]
    for name, relative in runtime_assets.FIXTURES.items():
        path = source / relative; path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(sample) if name.endswith('.json') else '>control\nAAAA\n')
    receipt = runtime_assets.populate(source, target, spec)
    assert receipt['files'] and not (target / 'docker').exists()
    assert not (target / 'upstream').exists() and not (target / 'suite/validation').exists()
    assert (source / 'suite/validation/old/large-result').exists()
    state = json.loads((target / 'suite/control.json').read_text())
    assert state['gpu_validation'] == 'not_run' and 'validation_evidence' not in state
    assert (target / 'weights/link').read_text() == 'weights control'
    with patch.dict(os.environ, SNAPSHOT_ROOT=str(target), SNAPSHOT_MANIFEST='suite-assets.sha256'):
        runpy.run_module('infra.image.snapshot.verify', run_name='__main__')
    stage_fixtures.stage(target, folder / 'checks', PROJECT)
    assert (folder / 'checks/fixtures/fast.json').exists()
    assert (folder / 'checks/freebindcraft.py').read_bytes() == (PROJECT / 'infra/checks/fixtures/freebindcraft.py').read_bytes()
    blobs = {}
    s3 = SimpleNamespace(upload_file=lambda name, bucket, key: blobs.update({key: Path(name).read_bytes()}),
                         get_object=lambda **kw: {'Body': io.BytesIO(blobs[kw['Key']])})
    with patch('boto3.client', return_value=s3):
        archive = runtime_assets.archive_history(source, 'offline', 'jobs/control')
        assert archive['verified']
    (source / 'weights/escape').symlink_to(folder / 'outside')
    (folder / 'outside').write_text('outside')
    rejected(lambda: runtime_assets.populate(source, folder / 'bad-runtime', spec))
    print('Offline runtime payload: selected assets, stripped history/cache, reset GPU evidence, symlinks, manifest, fixture staging and archive readback passed.')


def preservation(folder):
    """Drive the real preservation orchestration with host/AWS calls intercepted."""
    scripts, volumes, snapshots, deleted, copies = [], {}, [], [], []
    source = 'vol-00000000000000001'
    runtime = 'vol-00000000000000002'
    restored = 'vol-00000000000000003'
    volumes[source] = {'Size': 600, 'AvailabilityZone': 'us-west-2b', 'Attachments': []}

    def create_volume(**kw):
        ident = restored if 'SnapshotId' in kw else runtime
        if ident == runtime:
            assert kw['ClientToken'] == 'runtime-' + source
        volumes[ident] = {'Attachments': [], **kw}
        return {'VolumeId': ident}

    def attach(**kw):
        volumes[kw['VolumeId']]['Attachments'] = [{'InstanceId': kw['InstanceId'], 'Device': kw['Device']}]

    def detach(**kw):
        volumes[kw['VolumeId']]['Attachments'] = []

    def create_snapshot(**kw):
        snapshots.append(kw)
        assert kw['VolumeId'] == runtime, 'Builder disk must never become the runtime snapshot'
        return {'SnapshotId': 'snap-offline'}

    def remote(script, timeout=7200):
        scripts.append(script)
        # Compile every Python heredoc and parse the shell; never execute host mutations.
        lines = script.splitlines()
        for i, line in enumerate(lines):
            if "<<'" in line and 'python' in line:
                marker = line.split("<<'", 1)[1].split("'", 1)[0]
                end = lines.index(marker, i + 1)
                compile('\n'.join(lines[i + 1:end]), '<preservation-host-control>', 'exec')
        subprocess.run(['bash', '-n'], input=script, text=True, check=True)
        return {'StandardOutputContent': json.dumps({'manifest_sha256': 'offline-digest',
                    'history': {'artifact': 'offline://archive', 'verified': True}})}

    ec2 = SimpleNamespace(create_volume=create_volume, describe_volumes=lambda VolumeIds: {'Volumes': [volumes[x] for x in VolumeIds]},
        attach_volume=attach, detach_volume=detach, delete_volume=lambda VolumeId: deleted.append(VolumeId),
        create_snapshot=create_snapshot, create_tags=lambda **kw: None,
        get_waiter=lambda name: SimpleNamespace(wait=lambda **kw: None))
    def copy_manifest(**kw):
        copies.append(kw)
        if len(copies) == 1:
            raise RuntimeError('Interrupted manifest publication')

    s3 = SimpleNamespace(copy_object=copy_manifest, put_object=lambda **kw: None)
    with patch.object(preserve, 'STATE', folder / 'preserve.json'), \
            patch.object(preserve, 'state', {}, create=True), patch.object(preserve, 'volume', source, create=True), \
            patch.object(preserve, 'instance', 'offline-cpu', create=True), patch.object(preserve, 'ec2', ec2, create=True), \
            patch.object(preserve, 'remote', side_effect=remote), patch.object(campaign, 'bundle', return_value='offline-source'), \
            patch.object(campaign, 'base', {'Bucket': 'offline'}, create=True), patch.object(campaign.infra, 'aws', return_value=s3):
        preserve.prepare()
        assert preserve.state['assets_prepared'] and preserve.state['history_archive']['verified']
        try:
            preserve.snapshot()
        except RuntimeError as exc:
            assert str(exc) == 'Interrupted manifest publication'
        else:
            raise AssertionError('Interrupted manifest publication was hidden')
        assert preserve.state['snapshot'] == 'snap-offline'
        preserve.snapshot()
        assert len(snapshots) == 1
        assert len(copies) == 2 and copies[0] == copies[1]
        assert not deleted
        preserve.verify()
        assert preserve.state['cpu_restore_verified'] and preserve.state['runtime_volume_deleted']
        assert deleted == [restored, runtime] and source not in deleted
        preserve.verify()
        assert deleted == [restored, runtime]
    print('Offline CPU preservation: separate payload snapshot, generated host scripts, interrupted manifest publication, fresh-restore gate and idempotent temporary-volume cleanup passed.')


if __name__ == '__main__':
    with tempfile.TemporaryDirectory(prefix='obd-image-') as directory, \
            patch('socket.socket.connect', side_effect=AssertionError('Network forbidden')):
        folder = Path(directory)
        preparation_manifest(folder)
        payload(folder)
        preservation(folder)
