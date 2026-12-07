"""Provision the two regional archive services through the preparation entry point."""
from datetime import datetime, timedelta, timezone
from pathlib import Path

import boto3

from infra.aws.retention.archive import archive_bucket, optional_json
from infra.runtime.retention import encoded, sha256


def setup(region, *, apply=False):
    session = boto3.Session(region_name=region)
    account = session.client('sts').get_caller_identity()['Account']
    bucket = archive_bucket(account, region)
    result = dict(region=region, archive=bucket, worker_type='c7i.2xlarge', wake='hourly',
                  stop='after work or 20 hours', root_gib=40)
    if not apply:
        return result
    from infra.aws import deploy
    from infra.aws.bundle import source_archive
    deploy.REGION, deploy.SESSION = region, session
    deploy.apply('open-binder-design-archive', 'archive.yaml', {'BucketName': bucket})
    # Same canonical bundler as campaigns; all reviewed targets are included for
    # scientific compaction. Development code and historical notes stay excluded.
    package = source_archive({'target': 'trem2', 'evaluation_queue': [
        {'target': target} for target in ('bhrf1', 'tnfa', 'vegfa', 'egfr')]})
    digest = sha256(package)
    key = 'maintenance/source/' + digest + '.tar.gz'
    s3 = session.client('s3')
    s3.put_object(Bucket=bucket, Key=key, Body=package)
    if sha256(s3.get_object(Bucket=bucket, Key=key)['Body'].read()) != digest:
        raise ValueError('Archiver source readback failed')
    s3.put_object(Bucket=bucket, Key='maintenance/source/current.json', Body=encoded(dict(key=key, sha256=digest)))
    if optional_json(s3, bucket, 'policy/enabled.json') is None:
        s3.put_object(Bucket=bucket, Key='policy/enabled.json', Body=encoded({'enabled': False}), IfNoneMatch='*')
    root = Path(__file__).resolve().parents[3]
    bootstrap = (root / 'infra/runtime/retention_bootstrap.sh').read_text()
    bootstrap = bootstrap.replace('@PACKAGE_GUARD@', (root / 'infra/image/build/package_guard.sh').read_text())
    bootstrap = bootstrap.replace('@BUCKET@', bucket).replace('@REGION@', region)
    image = session.client('ssm').get_parameter(Name=
        '/aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id')['Parameter']['Value']
    zones = session.client('ec2').describe_availability_zones(Filters=[{'Name': 'state', 'Values': ['available']}])['AvailabilityZones']
    outputs = deploy.apply('open-binder-design-archive-worker', 'archive_worker.yaml', dict(Bucket=bucket,
        ImageId=image, AvailabilityZone=zones[0]['ZoneName'], Bootstrap=bootstrap,
        Deadline=(datetime.now(timezone.utc) + timedelta(hours=24)).strftime('%Y-%m-%dT%H:%M:%S')))
    return {**result, **outputs, 'source_sha256': digest, 'processing_enabled': False}


def pin(session, artifact, reason, *, apply=False):
    """Pins must precede migration; they cannot resurrect a discarded raw file."""
    import re
    from urllib.parse import urlparse
    from infra.runtime.retained import mapping
    s3 = session.client('s3')
    bucket = archive_bucket(session.client('sts').get_caller_identity()['Account'], session.region_name)
    policy = optional_json(s3, bucket, 'policy/pins.json') or {'artifacts': [], 'snapshots': [], 'reasons': {}}
    group = 'snapshots' if re.fullmatch('snap-[0-9a-f]+', artifact) else 'artifacts'
    if group == 'artifacts':
        uri = urlparse(artifact)
        if uri.scheme != 's3' or not uri.netloc or not uri.path or uri.query or uri.fragment:
            raise ValueError('Expected an original S3 URI or a snapshot ID')
        region = s3.get_bucket_location(Bucket=uri.netloc)['LocationConstraint']
        if region != session.region_name:
            raise ValueError('Pin must use the original artifact region')
        found = mapping(s3, uri.netloc, uri.path.lstrip('/'))
        if found and found[1]['retained']['kind'] != 'original':
            raise ValueError('History already migrated; a new raw-archive pin is too late')
    policy[group] = sorted(set(policy.get(group, [])) | {artifact})
    policy.setdefault('reasons', {})[artifact] = reason
    if apply:
        s3.put_object(Bucket=bucket, Key='policy/pins.json', Body=encoded(policy))
        if optional_json(s3, bucket, 'policy/pins.json') != policy:
            raise ValueError('Pin readback failed')
    return policy
