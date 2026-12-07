"""Trusted regional CPU maintenance; invoked by its systemd service, never an agent."""
from concurrent.futures import ThreadPoolExecutor, as_completed
import fcntl
import json
from pathlib import Path
import sys
import time

import boto3

from infra.aws.retention.archive import archive_bucket, eligibility, migrate, optional_json
from infra.aws.retention.cleanup import cleanup
from infra.aws.retention.compaction import compact_deployment, collect_unreferenced
from infra.aws.retention.lock import regional_lock
from infra.runtime.retention import encoded


def run(region):
    root = Path('/var/lib/open-binder-design-retention')
    root.mkdir(exist_ok=True)
    with (root / 'lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        session = boto3.Session(region_name=region)
        account = session.client('sts').get_caller_identity()['Account']
        s3 = session.client('s3')
        destination = archive_bucket(account, region)
        policy = optional_json(s3, destination, 'policy/enabled.json') or {}
        if policy.get('enabled') is not True:
            print('Archive processing disabled', flush=True)
            return
        with regional_lock(session):
            maintain(session, destination, root)


def maintain(session, destination, root):
    region, s3 = session.region_name, session.client('s3')
    report = dict(started_at=time.time(), region=region, buckets=[], errors=[], protected=[])
    try:
        report['cleanup'] = cleanup(session, apply=True)
    except Exception as exc:
        report['errors'].append(dict(operation='cleanup', error=str(exc)))
    candidates = []
    for bucket in s3.list_buckets()['Buckets']:
        name = bucket['Name']
        if not name.startswith('open-binder-design-base-'):
            continue
        if (s3.get_bucket_location(Bucket=name)['LocationConstraint'] or 'us-east-1') != region:
            continue
        gate = eligibility(session, name)
        if gate['eligible']:
            candidates.append(name)
        else:
            report['protected'].append(dict(bucket=name, **gate))
    report['candidates'] = candidates
    s3.put_object(Bucket=destination, Key='maintenance/latest.json', Body=encoded(report))

    def process(name):
        local = root / name
        client_session = boto3.Session(region_name=region)
        result = migrate(client_session, name, local, apply=True)
        if not result.get('unchanged') or not optional_json(s3, destination, 'compacted/' + name + '/status.json'):
            result['compaction'] = compact_deployment(client_session, name, local)
            result['changed'] = True
        return result

    with ThreadPoolExecutor(max_workers=8) as pool:
        pending = {pool.submit(process, name): name for name in candidates}
        for future in as_completed(pending):
            try:
                report['buckets'].append(future.result())
            except Exception as exc:
                report['errors'].append(dict(bucket=pending[future], error=str(exc)))
            s3.put_object(Bucket=destination, Key='maintenance/latest.json', Body=encoded(report))
    pending = optional_json(s3, destination, 'maintenance/collection-pending.json') or {}
    if not report['errors'] and (pending.get('pending') or any(r.get('changed') for r in report['buckets'])):
        try:
            report['collection'] = collect_unreferenced(session, root, apply=True)
        except Exception as exc:
            report['errors'].append(dict(operation='collection', error=str(exc)))
    report['finished_at'] = time.time()
    s3.put_object(Bucket=destination, Key='maintenance/latest.json', Body=encoded(report))
    s3.put_object(Bucket=destination, Key=f"maintenance/runs/{int(report['started_at'])}.json", Body=encoded(report))
    print(json.dumps(report), flush=True)
    if report['errors']:
        raise RuntimeError('Archive maintenance had failures; originals retained for failed objects')


if __name__ == '__main__':
    run(sys.argv[1])
