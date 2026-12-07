"""Resolve original artifact URIs after regional migration without changing receipts."""
import hashlib
import json
from pathlib import Path
from urllib.parse import urlparse

import boto3
from botocore.exceptions import ClientError

from infra.runtime.retention import HistoryStore, encoded, restore, sha256


def mapping(s3, bucket, key, version=''):
    account = boto3.client('sts').get_caller_identity()['Account']
    ident = sha256(encoded([bucket, key, version]))
    try:
        original_region = s3.get_bucket_location(Bucket=bucket)['LocationConstraint']
    except ClientError as exc:
        if exc.response['Error']['Code'] not in ('NoSuchBucket', '404'):
            raise
        original_region = None
    regions = [original_region] if original_region in ('us-east-2', 'us-west-2') else ['us-east-2', 'us-west-2']
    for region in regions:
        destination = f'open-binder-design-archive-{account}-{region}'
        try:
            result = s3.get_object(Bucket=destination, Key='references/' + bucket + '/' + ident + '.json')
        except ClientError as exc:
            if exc.response['Error']['Code'] not in ('NoSuchKey', 'NoSuchBucket', '404'):
                raise
        else:
            with result['Body'] as body:
                value = json.load(body)
            if value['origin']['bucket'] != bucket or value['origin']['key'] != key:
                raise ValueError('Archive reference identity mismatch')
            from infra.aws.retention.compaction import effective
            version_ident = sha256(encoded([bucket, key, value['origin']['version']]))
            return destination, effective(s3, destination, version_ident, value)
    return None


def get_object(s3, *, Bucket, Key, **args):
    try:
        return s3.get_object(Bucket=Bucket, Key=Key, **args)
    except ClientError as exc:
        if exc.response['Error']['Code'] not in ('NoSuchKey', 'NoSuchBucket', 'NoSuchVersion', '404'):
            raise
        original_error = exc
    found = mapping(s3, Bucket, Key, args.get('VersionId', ''))
    if not found:
        raise original_error
    destination, receipt = found
    ref = receipt['retained']
    if ref['kind'] != 'original':
        raise ValueError('This periodic capture is a history manifest; use prepare.py archive-get to restore its directory')
    args.pop('VersionId', None)
    return s3.get_object(Bucket=destination, Key=ref['key'], **args)


def retrieve(session, artifact, output):
    uri = urlparse(artifact)
    if uri.scheme != 's3' or not uri.netloc or uri.query or uri.fragment:
        raise ValueError('Expected an original S3 artifact URI')
    s3 = session.client('s3')
    key = uri.path.lstrip('/')
    destination = Path(output)
    if destination.exists():
        raise ValueError('Output must not already exist')
    found = mapping(s3, uri.netloc, key)
    if found and found[1]['retained']['kind'] == 'history':
        store = HistoryStore(s3=s3, bucket=found[0])
        try:
            return restore(store, found[1]['retained'], destination)
        finally:
            store.close()
    digest = hashlib.sha256()
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_name(destination.name + '.partial')
    try:
        with get_object(s3, Bucket=uri.netloc, Key=key)['Body'] as body, temporary.open('xb') as stream:
            for chunk in iter(lambda: body.read(16 * 1024**2), b''):
                digest.update(chunk)
                stream.write(chunk)
        if found and digest.hexdigest() != found[1]['retained']['sha256']:
            raise ValueError('Retrieved original failed SHA256 verification')
        temporary.rename(destination)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise
    return dict(path=str(destination), sha256=digest.hexdigest())
