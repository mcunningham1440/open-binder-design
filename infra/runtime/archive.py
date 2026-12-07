"""Trusted snapshots: SQLite backup API, non-dereferencing archives, optional final readback."""
import argparse
import hashlib
import json
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import time

import boto3


def compressed_tar(target, args, verify):
    """Stream tar into gzip; never stage a full uncompressed copy on the root disk."""
    with target.open('wb') as output, tempfile.TemporaryFile() as errors:
        source = subprocess.Popen(['tar', '-cf', '-', '--exclude=lock', *args],
                                  stdout=subprocess.PIPE, stderr=errors)
        try:
            result = subprocess.run(['gzip', '-1'], stdin=source.stdout, stdout=output)
            source.stdout.close()
            code = source.wait()
        finally:
            source.stdout.close()
            if source.poll() is None:
                source.kill()
            source.wait()
        errors.seek(0, 2)
        errors.seek(max(0, errors.tell() - 3000))
        detail = errors.read().decode(errors='replace')
    if result.returncode or code not in (0, 1) or (verify and code):
        raise RuntimeError('Archive compression failed or source was not quiescent: ' + detail)
    if code == 1:
        print('Live files changed during backup; snapshot is for recovery', flush=True)


def archive(controller=False, verify=False):
    project=Path('/opt/open-binder-design/project');model=Path('/opt/open-binder-design-models/campaigns')
    config=json.loads((project/'.open-binder-design/aws.json').read_text())
    source=project/'.open-binder-design' if controller else model
    prefix='controller' if controller else 'workspace'
    with tempfile.TemporaryDirectory(prefix='campaign-backup-') as work:
        tmp=Path(work)
        for name in ('checkpoints.sqlite',) if controller else ('state.sqlite',):
            path=source/name
            if path.exists():
                with sqlite3.connect('file:'+str(path)+'?mode=ro',uri=True) as src,sqlite3.connect(tmp/name) as dst:src.backup(dst)
        # Final tarballs duplicate workspace files; their durable S3 receipts live
        # in state.sqlite. Preserve the original files and receipts, not nested gzip.
        paths=[name for name in (('timers','briefs','models','supervisors','evaluations','deployments') if controller else ('workspaces','logs','control')) if (source/name).exists()]
        if controller:
            paths += [p.name for p in sorted(source.glob('readiness-*.json'))]
        args=['-C',str(source),*(paths or ['--files-from','/dev/null'])]
        if not controller:
            # Keep the actual model receipts/artifacts that authorize reused readiness.
            assets=model.parent
            checks=[p.relative_to(assets).as_posix() for p in sorted((assets/'suite').glob('*.json'))]
            if (assets/'suite/validation').exists():checks.append('suite/validation')
            if checks:
                args+=['-C',str(assets),*checks]
        databases=[x.name for x in tmp.glob('*.sqlite')]
        if databases:args+=['-C',str(tmp),*databases]
        target=tmp/'evidence.tar.gz'
        compressed_tar(target,args,verify)
        digest=hashlib.sha256()
        with target.open('rb') as stream:
            for chunk in iter(lambda:stream.read(8*1024**2),b''):digest.update(chunk)
        key=f'jobs/campaign-backups/{prefix}/{int(time.time())}-{digest.hexdigest()}.tar.gz'
        s3=boto3.client('s3',region_name=config['Region'])
        s3.upload_file(str(target),config['Bucket'],key)
        if verify:
            restored=hashlib.sha256()
            with s3.get_object(Bucket=config['Bucket'],Key=key)['Body'] as stream:
                for chunk in iter(lambda:stream.read(8*1024**2),b''):restored.update(chunk)
            if restored.hexdigest()!=digest.hexdigest():raise ValueError('Controller backup readback mismatch')
        return dict(artifact='s3://'+config['Bucket']+'/'+key,sha256=digest.hexdigest(),verified=verify)


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--controller',action='store_true');p.add_argument('--verify',action='store_true');a=p.parse_args()
    print(json.dumps(archive(a.controller,a.verify)),flush=True)
