"""Regional archive migration and retention, operated through prepare.py."""
import hashlib
import json
from pathlib import Path
import time
import re
import tarfile
import threading

from botocore.exceptions import ClientError
from botocore.config import Config

from infra.runtime.retention import HistoryStore, capture, encoded, sha256, verify_capture

REGIONS = ('us-east-2', 'us-west-2')
REVIEW_SECONDS = 48 * 3600
RECOVERY_SECONDS = 60 * 86400
_STACK_LOCK = threading.Lock()
_LAST_STACK_CHECK = 0.0


def checked_stack(cfn, name):
    """Share CloudFormation's small request budget across the regional threads."""
    global _LAST_STACK_CHECK
    with _STACK_LOCK:
        time.sleep(max(0, 1.25 - (time.monotonic() - _LAST_STACK_CHECK)))
        _LAST_STACK_CHECK = time.monotonic()
        return cfn.describe_stacks(StackName=name)['Stacks'][0]


def archive_bucket(account, region):
    if region not in REGIONS or not account.isdigit() or len(account) != 12:
        raise ValueError('Unsupported project archive identity')
    return f'open-binder-design-archive-{account}-{region}'


def object_id(bucket, key, version=''):
    return sha256(encoded([bucket, key, version]))


def objects(s3, bucket, prefix=''):
    return [x for page in s3.get_paginator('list_objects_v2').paginate(Bucket=bucket, Prefix=prefix)
            for x in page.get('Contents', [])]


def read_json(s3, bucket, key, **extra):
    with s3.get_object(Bucket=bucket, Key=key, **extra)['Body'] as body:
        return json.load(body)


def optional_json(s3, bucket, key):
    try:
        return read_json(s3, bucket, key)
    except ClientError as exc:
        if exc.response['Error']['Code'] not in ('NoSuchKey', 'NoSuchBucket', '404'):
            raise
        return None


def refs(value):
    if isinstance(value, dict):
        if isinstance(value.get('artifact'), str) and value['artifact'].startswith('s3://'):
            yield value
        for v in value.values():
            yield from refs(v)
    elif isinstance(value, list):
        for v in value:
            yield from refs(v)


def eligibility(session, bucket, *, now=None, cache=None):
    """Require verified completion and stopped hosts; age alone never suffices."""
    s3 = session.client('s3')
    cache = {} if cache is None else cache

    def cached_record(obj):
        identity = (bucket, obj['Key'], obj['ETag'], obj['Size'], obj['LastModified'].isoformat())
        if identity not in cache:
            cache[identity] = read_json(s3, bucket, obj['Key'])
        return cache[identity]

    receipts = []
    for obj in objects(s3, bucket, 'jobs/deployment-retirement/'):
        if obj['Key'].endswith('/receipt.json'):
            receipt = cached_record(obj)
            if receipt.get('phase') == 'retired' and receipt.get('bucket') == bucket:
                receipts.append(receipt)
    now = time.time() if now is None else now
    protected, terminal_times = {}, []
    lifecycle = []
    for obj in objects(s3, bucket, 'jobs/campaign-lifecycle/'):
        if obj['Key'].endswith(('/receipt.json', '/status.json')):
            value = cached_record(obj)
            lifecycle.append((obj['LastModified'], value))
            for ref in refs(value):
                protected[ref['artifact']] = ref.get('sha256')
    if not receipts:
        latest = {}
        for _, record in sorted(lifecycle, key=lambda item: item[0]):
            latest[record.get('plan', {}).get('thread', '')] = record
        if not latest or '' in latest or any(r.get('phase') != 'finished' or
                not r.get('cleanup_verified') or not r.get('controller_stopped') for r in latest.values()):
            return {'eligible': False, 'reason': 'no verified terminal deployment'}
        ec2 = session.client('ec2')
        for r in latest.values():
            life = r['lifecycle']
            found = ec2.describe_instances(InstanceIds=[life['controller']])['Reservations']
            if any(i['State']['Name'] != 'stopped' for group in found for i in group['Instances']):
                return {'eligible': False, 'reason': 'controller not stopped'}
            terminal_times.append(r['finished_at'])
    for retirement in receipts:
        terminal = retirement.get('terminal_receipt') or {}
        terminal_times.append(terminal.get('finished_at') or retirement['retired_at'])
        for ref in refs(retirement):
            protected[ref['artifact']] = ref.get('sha256')
    if now - max(terminal_times) < REVIEW_SECONDS:
        return {'eligible': False, 'reason': '48-hour completion window', 'ready_at': max(terminal_times) + REVIEW_SECONDS}
    # A retired design deployment can still own inputs to an active evaluator.
    for obj in objects(s3, bucket, 'jobs/evaluation-requests/'):
        if obj['Key'].endswith('/owner.json'):
            if read_json(s3, bucket, obj['Key']).get('owner'):
                return {'eligible': False, 'reason': 'active deferred evaluation ownership'}
    # Verify that a deleted deployment identity was not recreated.
    cfn = session.client('cloudformation', config=Config(retries={'mode': 'standard', 'total_max_attempts': 10}))
    for retirement in receipts:
        name = retirement['stacks']['base']['id'].split('/')[1]
        try:
            live = checked_stack(cfn, name)
        except ClientError as exc:
            if exc.response['Error']['Code'] != 'ValidationError' or 'does not exist' not in str(exc):
                raise
        else:
            if live['StackStatus'] != 'DELETE_COMPLETE':
                return {'eligible': False, 'reason': 'deployment name exists again'}
    return dict(eligible=True, retired=receipts, protected=protected, completed_at=max(terminal_times))


def stream_hash(s3, bucket, key, **args):
    digest = hashlib.sha256()
    with s3.get_object(Bucket=bucket, Key=key, **args)['Body'] as body:
        for chunk in iter(lambda: body.read(16 * 1024**2), b''):
            digest.update(chunk)
    return digest.hexdigest()


def copy_original(s3, source, destination, key, version, size, expected=None):
    origin = dict(Bucket=source, Key=key, VersionId=version)
    digest = stream_hash(s3, source, key, VersionId=version)
    target = 'originals/' + digest
    named = re.search(r'([0-9a-f]{64})(?:\.tar\.gz)?$', key)
    expected = expected or (named.group(1) if named else None)
    if expected and digest != expected:
        raise ValueError('Receipt checksum mismatch: ' + key)
    try:
        prior = s3.head_object(Bucket=destination, Key=target)
    except ClientError as exc:
        if exc.response['Error']['Code'] not in ('404', 'NoSuchKey'):
            raise
        prior = None
    if prior:
        if prior['ContentLength'] != size or stream_hash(s3, destination, target) != digest:
            raise ValueError('Existing original differs from its content address')
        return dict(kind='original', key=target, sha256=digest, bytes=size)
    if size <= 5 * 1024**3:
        s3.copy_object(Bucket=destination, Key=target, CopySource=origin,
                       MetadataDirective='REPLACE', Metadata={'sha256': digest})
    else:
        upload = s3.create_multipart_upload(Bucket=destination, Key=target, Metadata={'sha256': digest})
        try:
            parts = []
            for index, start in enumerate(range(0, size, 128 * 1024**2), 1):
                part = s3.upload_part_copy(Bucket=destination, Key=target, UploadId=upload['UploadId'],
                    PartNumber=index, CopySource=origin,
                    CopySourceRange=f'bytes={start}-{min(size, start + 128 * 1024**2)-1}')
                parts.append(dict(PartNumber=index, ETag=part['CopyPartResult']['ETag']))
            s3.complete_multipart_upload(Bucket=destination, Key=target, UploadId=upload['UploadId'],
                                        MultipartUpload={'Parts': parts})
        except BaseException:
            s3.abort_multipart_upload(Bucket=destination, Key=target, UploadId=upload['UploadId'])
            raise
    if stream_hash(s3, destination, target) != digest:
        raise ValueError('Copied original failed SHA256 readback')
    return dict(kind='original', key=target, sha256=digest, bytes=size)


def migrate(session, source, cache_dir, *, apply=False, limit=None):
    """Journal each version before deletion; retain legacy buckets as URI catalogs.

    Ownership records remain in the source bucket because older frozen evaluators
    use their conditional writes. There is no unconditional source-bucket deletion.
    """
    account = session.client('sts').get_caller_identity()['Account']
    destination = archive_bucket(account, session.region_name)
    s3 = session.client('s3')
    if not source.startswith('open-binder-design-') or source == destination:
        raise ValueError('Expected a project deployment bucket')
    location = s3.get_bucket_location(Bucket=source)['LocationConstraint'] or 'us-east-1'
    if location != session.region_name:
        raise ValueError('Migration must stay in the source region')
    gate_cache = {}
    gate = eligibility(session, source, cache=gate_cache)
    if not gate['eligible']:
        return gate
    versions = [v for page in s3.get_paginator('list_object_versions').paginate(Bucket=source)
                for v in page.get('Versions', []) if not v['Key'].startswith('retention/')]
    pins = optional_json(s3, destination, 'policy/pins.json') or {'artifacts': []}
    protected = {**gate['protected'], **{uri: None for uri in pins['artifacts']}}
    report = dict(source=source, destination=destination, versions=len(versions),
                  source_bytes=sum(x['Size'] for x in versions), processed=0, deleted_bytes=0)
    if not apply:
        return report
    status_key = 'migrations/' + source + '/status.json'
    signature = lambda rows: sha256(encoded(sorted((v['Key'], v['VersionId'], v['Size']) for v in rows)))
    previous = optional_json(s3, destination, status_key)
    if previous and previous.get('remaining_signature') == signature(versions):
        return dict(previous, unchanged=True)
    cache_dir = Path(cache_dir)
    cache_dir.mkdir(parents=True, exist_ok=True)
    store = HistoryStore(s3=s3, bucket=destination, cache=str(cache_dir / (destination + '.sqlite')))
    pending_deletions = []

    def flush_deletions():
        if not pending_deletions:
            return
        if not eligibility(session, source, cache=gate_cache)['eligible']:
            raise ValueError('Deployment became ineligible during migration')
        response = s3.delete_objects(Bucket=source, Delete={'Objects': [
            dict(Key=v['Key'], VersionId=v['VersionId']) for v in pending_deletions], 'Quiet': True})
        if response.get('Errors'):
            raise ValueError('Source version deletion failed: ' + str(response['Errors']))
        report['deleted_bytes'] += sum(v['Size'] for v in pending_deletions)
        pending_deletions.clear()

    try:
        for obj in sorted(versions, key=lambda v: (v['LastModified'], v['Key'], v['VersionId'])):
            key, version = obj['Key'], obj['VersionId']
            if key.startswith('jobs/evaluation-requests/') and key.endswith('/owner.json'):
                continue
            refkey = 'references/' + source + '/' + object_id(source, key, version) + '.json'
            receipt = optional_json(s3, destination, refkey)
            origin = dict(bucket=source, key=key, version=version, etag=obj['ETag'],
                          bytes=obj['Size'], captured_at=obj['LastModified'].isoformat())
            if receipt and receipt['origin'] != origin:
                raise ValueError('Migration origin changed')
            if not receipt:
                uri = f's3://{source}/{key}'
                if key.startswith('jobs/campaign-backups/') and key.endswith('.tar.gz') and uri not in protected:
                    try:
                        with s3.get_object(Bucket=source, Key=key, VersionId=version)['Body'] as body:
                            match = re.search(r'-([0-9a-f]{64})\.tar\.gz$', key)
                            ref = capture(body, store, origin, expected_sha256=match.group(1) if match else None)
                        # Separate independent readback is mandatory before deletion.
                        checked = verify_capture(store, ref)
                        retained = dict(kind='history', **ref, verified=checked)
                    except (ValueError, tarfile.TarError) as exc:
                        # Unknown tar semantics retain exact compressed bytes;
                        # unsupported archives never justify losing a capture.
                        retained = copy_original(s3, source, destination, key, version, obj['Size'])
                        retained['history_fallback'] = str(exc)
                else:
                    retained = copy_original(s3, source, destination, key, version, obj['Size'], protected.get(uri))
                receipt = dict(schema=1, origin=origin, retained=retained, verified_at=time.time())
                store.write(refkey, encoded(receipt))
            # Both catalogs preserve original bucket/key/version. Original receipts
            # remain immutable; the catalog attests the verified replacement.
            if obj['IsLatest']:
                current = 'references/' + source + '/' + object_id(source, key) + '.json'
                s3.put_object(Bucket=destination, Key=current, Body=encoded(receipt))
                if read_json(s3, destination, current) != receipt:
                    raise ValueError('Latest reference readback failed')
                s3.put_object(Bucket=source, Key='retention/references/' + object_id(source, key) + '.json',
                              Body=encoded(dict(archive_bucket=destination, reference=current)))
            keep_control = key.startswith(('jobs/deployment-retirement/', 'jobs/campaign-lifecycle/'))
            # Existing stacks can still need their bootstrap/configuration assets.
            keep_control |= not gate['retired'] and (not key.startswith('jobs/campaign-backups/') or
                                                    f's3://{source}/{key}' in protected)
            if not keep_control:
                # Every replacement is durable before this small deletion batch.
                # Recheck live ownership/retirement immediately before its request;
                # explicit version IDs never remove a newer write at the same key.
                pending_deletions.append(obj)
                if len(pending_deletions) == 10:
                    flush_deletions()
            report['processed'] += 1
            print(json.dumps(dict(source=source, key=key, kind=receipt['retained']['kind'],
                                  processed=report['processed'], removed_bytes=report['deleted_bytes'])), flush=True)
            if report['processed'] % 10 == 0:
                s3.put_object(Bucket=destination, Key='maintenance/progress/' + source + '.json',
                              Body=encoded(dict(report, current_key=key, updated_at=time.time())))
            if limit and report['processed'] >= limit:
                break
        flush_deletions()
        report['finished_at'] = time.time()
        if gate['retired'] and not limit:
            report['aborted_multipart_uploads'] = 0
            for page in s3.get_paginator('list_multipart_uploads').paginate(Bucket=source):
                for upload in page.get('Uploads', []):
                    if not eligibility(session, source, cache=gate_cache)['eligible']:
                        raise ValueError('Deployment became active before multipart cleanup')
                    s3.abort_multipart_upload(Bucket=source, Key=upload['Key'], UploadId=upload['UploadId'])
                    report['aborted_multipart_uploads'] += 1
        remaining = [v for page in s3.get_paginator('list_object_versions').paginate(Bucket=source)
                     for v in page.get('Versions', []) if not v['Key'].startswith('retention/')]
        if not limit:
            report['remaining_signature'] = signature(remaining)
        s3.put_object(Bucket=destination, Key=status_key, Body=encoded(report))
    finally:
        store.close()
    return report
