"""Whole-deployment selection protection and regional mark/sweep, under one lock."""
import gzip
import json
from pathlib import Path
import sqlite3
import tarfile
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

from infra.aws.retention.archive import archive_bucket, eligibility, object_id, objects, optional_json, read_json
from infra.runtime.retention import HistoryStore, encoded, file_bytes, manifest, sha256, verify_capture
from infra.runtime.screened_history import compact, selection, target_definitions, text_candidate


def receipts(s3, destination, source=''):
    seen = set()
    prefix = 'references/' + (source + '/' if source else '')
    with ThreadPoolExecutor(max_workers=8) as pool:
        for value in pool.map(lambda obj: read_json(s3, destination, obj['Key']), objects(s3, destination, prefix)):
            origin = value['origin']
            ident = object_id(origin['bucket'], origin['key'], origin['version'])
            if ident not in seen:
                seen.add(ident)
                yield ident, value


def effective(s3, destination, ident, receipt):
    override = optional_json(s3, destination, 'compacted/' + receipt['origin']['bucket'] + '/' + ident + '.json')
    if override:
        if override['origin'] != receipt['origin']:
            raise ValueError('Compaction reference origin differs')
        return override
    return receipt


def compact_deployment(session, source, cache_dir):
    """Run only after a complete lossless migration; all temporal selections count.

    Exact final/recovery/pinned archives stay intact. Their metadata joins the
    selection union. Raw manifests remain audit evidence; effective references
    explicitly supersede them before any unreachable chunk is collected.
    """
    s3 = session.client('s3')
    destination = archive_bucket(session.client('sts').get_caller_identity()['Account'], session.region_name)
    gate_cache = {}
    gate = eligibility(session, source, cache=gate_cache)
    if not gate['eligible']:
        return gate
    values = list(receipts(s3, destination, source))
    # Any unmigrated current/noncurrent backup prevents lossy processing.
    identities = {ident for ident, _ in values}
    for page in s3.get_paginator('list_object_versions').paginate(Bucket=source, Prefix='jobs/campaign-backups/'):
        for obj in page.get('Versions', []):
            if object_id(source, obj['Key'], obj['VersionId']) not in identities:
                return dict(eligible=False, reason='unmigrated backup version')
    version_set = sha256(encoded(sorted(identities)))
    status_key = 'compacted/' + source + '/status.json'
    done = optional_json(s3, destination, status_key)
    if done and done.get('version_set') == version_set:
        return done
    if done:
        # Reusing a completed deployment could introduce later selections. Do not
        # silently apply an old lossy policy to a different campaign incarnation.
        raise ValueError('Deployment gained versions after scientific compaction; review required')
    root = Path(cache_dir)
    root.mkdir(parents=True, exist_ok=True)
    store = HistoryStore(s3=s3, bucket=destination, cache=str(root / 'compaction-blobs.sqlite'))
    evidence = sqlite3.connect(root / 'selection.sqlite')
    evidence.execute('CREATE TABLE IF NOT EXISTS evidence (name TEXT, sha TEXT, data BLOB, PRIMARY KEY(name,sha))')
    evidence.execute('CREATE TABLE IF NOT EXISTS scanned (id TEXT PRIMARY KEY)')
    try:
        for ident, receipt in values:
            ref, origin = receipt['retained'], receipt['origin']
            if evidence.execute('SELECT 1 FROM scanned WHERE id=?', (ident,)).fetchone():
                continue
            if ref['kind'] == 'history':
                for row in manifest(store, ref)['members']:
                    if 'chunks' in row and text_candidate(row['name']):
                        if not evidence.execute('SELECT 1 FROM evidence WHERE name=? AND sha=?', (row['name'], row['sha256'])).fetchone():
                            payload = b''.join(file_bytes(store, row))
                            evidence.execute('INSERT INTO evidence VALUES (?,?,?)', (row['name'], row['sha256'], payload))
            elif origin['key'].endswith('.tar.gz') and origin['key'].startswith(('jobs/campaign-finals/', 'jobs/campaign-backups/')):
                with s3.get_object(Bucket=destination, Key=ref['key'])['Body'] as stream:
                    with tarfile.open(fileobj=stream, mode='r|gz') as archive:
                        for member in archive:
                            if member.isfile() and text_candidate(member.name):
                                payload = archive.extractfile(member).read()
                                evidence.execute('INSERT OR IGNORE INTO evidence VALUES (?,?,?)', (member.name, sha256(payload), payload))
            evidence.execute('INSERT INTO scanned VALUES (?)', (ident,))
            evidence.commit()
        try:
            protection = selection(evidence.execute('SELECT name,data FROM evidence'))
        except ValueError as exc:
            # Unknown/incomplete selection evidence forbids lossy changes, but
            # the verified lossless history still completes the retention pass.
            result = dict(source=source, version_set=version_set, summarized_files=0,
                          retained_lossless=True, reason=str(exc), finished_at=time.time())
            store.write(status_key, encoded(result))
            return result
        proof = dict(version_set=version_set, protection=protection, source=source,
                     scope='all migrated periodic captures and all exact final/recovery archives')
        store.write('compacted/' + source + '/protection-' + version_set + '.json.gz', gzip.compress(encoded(proof), mtime=0))
        # Persist collection intent before any effective reference can abandon
        # raw chunks. A timeout after compaction must not skip GC on the next wake.
        s3.put_object(Bucket=destination, Key='maintenance/collection-pending.json', Body=encoded({'pending': True}))
        targets, cache = target_definitions(Path(__file__).resolve().parents[3]), {}
        count, changed = 0, 0
        for ident, receipt in values:
            ref = receipt['retained']
            if ref['kind'] != 'history':
                continue
            key = 'compacted/' + source + '/' + ident + '.json'
            saved = optional_json(s3, destination, key)
            if saved:
                count += saved.get('summarized_files', 0)
                continue
            transformed, number = compact(store, ref, protection, targets, cache)
            if number:
                if not eligibility(session, source, cache=gate_cache)['eligible']:
                    raise ValueError('Deployment became active during compaction')
                checked = verify_capture(store, transformed)
                store.write(key, encoded(dict(receipt, retained=dict(transformed, kind='history', verified=checked),
                                              summarized_files=number, protection_version_set=version_set)))
                changed += 1
                count += number
            print(json.dumps(dict(compacting=source, summarized_files=count, changed_captures=changed)), flush=True)
        result = dict(source=source, version_set=version_set, summarized_files=count,
                      candidates=len(protection['candidates']), protected=len(protection['protected']), finished_at=time.time())
        store.write(status_key, encoded(result))
        return result
    finally:
        evidence.close()
        store.close()


def collect_unreferenced(session, cache_dir, *, apply=False):
    """Delete only unreachable blob versions, after all writers release local stores.

    Caller MUST hold the regional exclusion lock. Raw manifests and immutable
    migration receipts remain audit evidence; effective references are the roots.
    No grace-period heuristic or last-modified age substitutes for reachability.
    """
    s3 = session.client('s3')
    destination = archive_bucket(session.client('sts').get_caller_identity()['Account'], session.region_name)
    root = Path(cache_dir)
    root.mkdir(parents=True, exist_ok=True)
    index = sqlite3.connect(root / 'reachable.sqlite')
    index.execute('DROP TABLE IF EXISTS live')
    index.execute('CREATE TABLE live (sha TEXT PRIMARY KEY)')
    store = HistoryStore(s3=s3, bucket=destination)
    try:
        if apply:
            s3.put_object(Bucket=destination, Key='maintenance/collection-pending.json', Body=encoded({'pending': True}))
        seen = set()
        for ident, receipt in receipts(s3, destination):
            ref = effective(s3, destination, ident, receipt)['retained']
            if ref['kind'] != 'history' or ref['key'] in seen:
                continue
            seen.add(ref['key'])
            for row in manifest(store, ref)['members']:
                index.executemany('INSERT OR IGNORE INTO live VALUES (?)', [(h,) for h in row.get('chunks', [])])
        index.commit()
        if apply:
            # Invalidate caches on every host BEFORE deleting the first blob;
            # a crash halfway through collection must also fail safely.
            s3.put_object(Bucket=destination, Key='policy/blob-generation', Body=str(uuid.uuid4()).encode())
        count, size, batch = 0, 0, []
        # Version-specific deletion actually releases billed storage in a
        # versioned bucket. A delete marker alone would not save any bytes.
        for page in s3.get_paginator('list_object_versions').paginate(Bucket=destination, Prefix='blobs/'):
            for obj in page.get('Versions', []):
                digest = Path(obj['Key']).name.removesuffix('.gz')
                if index.execute('SELECT 1 FROM live WHERE sha=?', (digest,)).fetchone():
                    continue
                count += 1
                size += obj['Size']
                batch.append(dict(Key=obj['Key'], VersionId=obj['VersionId']))
                if len(batch) == 1000:
                    if apply:
                        response = s3.delete_objects(Bucket=destination, Delete={'Objects': batch, 'Quiet': True})
                        if response.get('Errors'):
                            raise ValueError('Blob collection failed: ' + str(response['Errors']))
                    batch = []
        if batch and apply:
            response = s3.delete_objects(Bucket=destination, Delete={'Objects': batch, 'Quiet': True})
            if response.get('Errors'):
                raise ValueError('Blob collection failed: ' + str(response['Errors']))
        if apply:
            # Persistent acceleration caches cannot attest a collected blob.
            for path in root.rglob('*.sqlite'):
                if path.name in ('selection.sqlite', 'reachable.sqlite'):
                    continue
                with sqlite3.connect(path) as cache:
                    if cache.execute("SELECT 1 FROM sqlite_master WHERE name='blobs'").fetchone():
                        cache.execute('DELETE FROM blobs')
        result = dict(unreferenced_versions=count, bytes=size, applied=apply, manifests=len(seen))
        if apply:
            s3.put_object(Bucket=destination, Key='maintenance/collection-pending.json',
                          Body=encoded(dict(pending=False, result=result, finished_at=time.time())))
        return result
    finally:
        store.close()
        index.close()
