"""A non-expiring regional exclusion lock; crashes fail closed for operator review."""
from contextlib import contextmanager
import os
import time
import uuid
from pathlib import Path
from botocore.exceptions import ClientError

from infra.aws.retention.archive import archive_bucket
from infra.runtime.retention import encoded


@contextmanager
def regional_lock(session):
    s3 = session.client('s3')
    bucket = archive_bucket(session.client('sts').get_caller_identity()['Account'], session.region_name)
    key = 'policy/operation-lock.json'
    boot = Path('/proc/sys/kernel/random/boot_id')
    value = dict(token=str(uuid.uuid4()), host=os.uname().nodename, pid=os.getpid(), started_at=time.time(),
                 boot_id=boot.read_text().strip() if boot.exists() else None)
    try:
        response = s3.put_object(Bucket=bucket, Key=key, Body=encoded(value), IfNoneMatch='*')
    except ClientError as exc:
        if exc.response['Error']['Code'] not in ('PreconditionFailed', '412'):
            raise
        import json
        prior = s3.get_object(Bucket=bucket, Key=key)
        old = json.load(prior['Body'])
        # Only the same Linux worker may reclaim its own dead process/reboot.
        # Remote/operator locks never expire based merely on elapsed time.
        dead = False
        if value['boot_id'] and old.get('host') == value['host']:
            if old.get('boot_id') and old['boot_id'] != value['boot_id']:
                dead = True
            elif old.get('boot_id') == value['boot_id']:
                try:
                    os.kill(old['pid'], 0)
                except ProcessLookupError:
                    dead = True
        if not dead:
            raise RuntimeError('Regional archival operation is already locked; inspect the recorded owner') from exc
        s3.delete_object(Bucket=bucket, Key=key, IfMatch=prior['ETag'])
        response = s3.put_object(Bucket=bucket, Key=key, Body=encoded(value), IfNoneMatch='*')
    try:
        yield
    finally:
        # Never expire/reclaim a lock while another process might still be alive.
        s3.delete_object(Bucket=bucket, Key=key, IfMatch=response['ETag'])
