"""Retirement-owned snapshot expiry and finalizer cleanup; no campaign teardown."""
from datetime import datetime, timezone
import json
import time

from botocore.exceptions import ClientError

from infra.aws.retention.archive import archive_bucket, objects, optional_json, read_json, object_id, RECOVERY_SECONDS
from infra.runtime.retention import HistoryStore, encoded


def retirements(session):
    s3 = session.client('s3')
    records = []
    for bucket in s3.list_buckets()['Buckets']:
        name = bucket['Name']
        if not name.startswith('open-binder-design-'):
            continue
        if (s3.get_bucket_location(Bucket=name)['LocationConstraint'] or 'us-east-1') != session.region_name:
            continue
        for obj in objects(s3, name, 'jobs/deployment-retirement/'):
            if obj['Key'].endswith('/receipt.json'):
                record = read_json(s3, name, obj['Key'])
                if record.get('phase') == 'retired' and record.get('bucket') == name:
                    records.append(record)
    return records


def covered(s3, destination, retirement):
    """Require preserved exact final archives, not just an age tag."""
    if not retirement.get('archives'):
        return False
    for ref in retirement['archives']:
        from urllib.parse import urlparse
        uri = urlparse(ref['artifact'])
        key = uri.path.lstrip('/')
        mapping = optional_json(s3, destination,
            'references/' + uri.netloc + '/' + object_id(uri.netloc, key) + '.json')
        if mapping:
            retained = mapping['retained']
            if retained['kind'] != 'original' or retained['sha256'] != ref['sha256']:
                return False
            head = s3.head_object(Bucket=destination, Key=retained['key'])
            if head.get('Metadata', {}).get('sha256') != ref['sha256']:
                return False
        else:
            expected = retirement.get('verified', {}).get(key)
            if not expected:
                return False
            actual = s3.head_object(Bucket=uri.netloc, Key=key)
            if any(actual.get(k) != expected.get(k) for k in ('ETag', 'VersionId', 'ContentLength')):
                return False
    return True


def cleanup(session, *, apply=False, now=None):
    account = session.client('sts').get_caller_identity()['Account']
    destination = archive_bucket(account, session.region_name)
    s3, ec2, ssm, iam = (session.client(name) for name in ('s3', 'ec2', 'ssm', 'iam'))
    store = HistoryStore(s3=s3, bucket=destination)
    records = retirements(session)
    report = dict(snapshot_expiry=[], finalizers=[], skipped=[])
    now = time.time() if now is None else now
    pins = optional_json(s3, destination, 'policy/pins.json') or {}
    images = [i for page in ec2.get_paginator('describe_images').paginate(Owners=['self']) for i in page['Images']]
    image_snapshots = {m['Ebs']['SnapshotId'] for i in images for m in i.get('BlockDeviceMappings', []) if 'Ebs' in m}
    for retirement in records:
        ident = retirement['snapshot']
        try:
            snap = ec2.describe_snapshots(SnapshotIds=[ident])['Snapshots'][0]
        except ClientError as exc:
            if exc.response['Error']['Code'] == 'InvalidSnapshot.NotFound':
                continue
            raise
        tags = {t['Key']: t['Value'] for t in snap.get('Tags', [])}
        if (tags.get('Retirement') != retirement['id'] or tags.get('Controller') != retirement['controller']
                or snap['VolumeId'] != retirement['disk']['id'] or not snap['Encrypted']):
            raise ValueError('Controller snapshot ownership mismatch')
        expires = retirement['retired_at'] + RECOVERY_SECONDS
        entry = dict(snapshot=ident, expires_at=datetime.fromtimestamp(expires, timezone.utc).isoformat(),
                     action='retain')
        pinned = tags.get('RetentionPinned', '').lower() == 'true' or ident in pins.get('snapshots', [])
        if pinned or ident in image_snapshots:
            entry['action'] = 'pinned'
        elif now >= expires:
            if not covered(s3, destination, retirement):
                entry['action'] = 'blocked_archive_coverage'
            else:
                entry['action'] = 'delete'
                if apply:
                    key = 'maintenance/snapshots/' + ident + '.json'
                    store.write(key, encoded(dict(snapshot=ident, retirement=retirement, expires_at=expires,
                                                 archive_coverage_verified=True)))
                    ec2.delete_snapshot(SnapshotId=ident)
        if apply and entry['action'] == 'retain':
            ec2.create_tags(Resources=[ident], Tags=[dict(Key='RetentionExpiresAt', Value=entry['expires_at']),
                                                   dict(Key='RetentionPolicy', Value='controller-recovery-60-days')])
        report['snapshot_expiry'].append(entry)
    # A retirement verifier can use the same role as a completed run finalizer.
    # Any active project automation fences this sweep, including unknown statuses.
    terminal = {'Success', 'TimedOut', 'Cancelled', 'Failed', 'Rejected', 'CompletedWithSuccess',
                'CompletedWithFailure', 'Exited'}
    for page in ssm.get_paginator('describe_automation_executions').paginate():
        for item in page['AutomationExecutionMetadataList']:
            if item['DocumentName'].startswith('open-binder-design-') and item['AutomationExecutionStatus'] not in terminal:
                report['skipped'].append('active automation: ' + item['DocumentName'])
    if report['skipped']:
        store.close()
        return report
    retired = {(r['bucket'], r['controller']) for r in records}
    scheduled_roles = set()
    scheduler = session.client('scheduler')
    for page in scheduler.get_paginator('list_schedules').paginate(NamePrefix='open-binder-design-'):
        for item in page['Schedules']:
            schedule = scheduler.get_schedule(Name=item['Name'], GroupName=item['GroupName'])
            scheduled_roles.add(schedule['Target']['RoleArn'])
    for page in ssm.get_paginator('list_documents').paginate(Filters=[{'Key': 'Owner', 'Values': ['Self']}]):
        for doc in page['DocumentIdentifiers']:
            name = doc['Name']
            if not name.startswith('open-binder-design-finish-'):
                continue
            body = json.loads(ssm.get_document(Name=name, DocumentFormat='JSON')['Content'])
            payloads = [step.get('inputs', {}).get('InputPayload', {}) for step in body.get('mainSteps', [])]
            fixed = next((p for p in payloads if 'bucket' in p and 'controller' in p), None)
            if not fixed or (fixed['bucket'], fixed['controller']) not in retired:
                continue
            role_arn = f'arn:aws:iam::{account}:role/{name}'
            if body.get('assumeRole') != role_arn:
                raise ValueError('Finalizer role identity mismatch')
            if role_arn in scheduled_roles:
                report['skipped'].append('role still referenced by a schedule: ' + name)
                continue
            if ssm.list_associations(AssociationFilterList=[{'key': 'Name', 'value': name}])['Associations']:
                report['skipped'].append('document has associations: ' + name)
                continue
            try:
                role = iam.get_role(RoleName=name)['Role']
                profiles = iam.list_instance_profiles_for_role(RoleName=name)['InstanceProfiles']
                attached = iam.list_attached_role_policies(RoleName=name)['AttachedPolicies']
                if profiles or attached:
                    report['skipped'].append('role has unexpected consumers: ' + name)
                    continue
                policies = {p: iam.get_role_policy(RoleName=name, PolicyName=p)['PolicyDocument']
                            for p in iam.list_role_policies(RoleName=name)['PolicyNames']}
                if set(policies) - {'FinishThisCampaign'}:
                    report['skipped'].append('role has additional policies: ' + name)
                    continue
            except iam.exceptions.NoSuchEntityException:
                role, policies = None, {}
            versions = []
            for vp in ssm.get_paginator('list_document_versions').paginate(Name=name):
                for version in vp['DocumentVersions']:
                    document = ssm.get_document(Name=name, DocumentVersion=version['DocumentVersion'], DocumentFormat='JSON')
                    versions.append(dict(version=version['DocumentVersion'], content=json.loads(document['Content'])))
            export = dict(name=name, documents=versions, role=role, policies=policies)
            # SDK timestamps in role metadata are recorded, never executed.
            export = json.loads(json.dumps(export, default=str))
            entry = dict(document=name, role=name if role else None, versions=len(versions))
            if apply:
                store.write('maintenance/finalizers/' + name + '.json', encoded(export))
                ssm.delete_document(Name=name, Force=True)
                if role:
                    for policy in policies:
                        iam.delete_role_policy(RoleName=name, PolicyName=policy)
                    iam.delete_role(RoleName=name)
            report['finalizers'].append(entry)
    store.close()
    return report
