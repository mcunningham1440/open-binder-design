"""Content-addressed campaign history; never execute or extract archived agent code."""
import gzip
import hashlib
import json
from pathlib import Path, PurePosixPath
import shutil
import sqlite3
import tarfile


def validate_members(rows):
    latest = {safe_name(row['name']): row for row in rows}
    for name, row in latest.items():
        for parent in PurePosixPath(name).parents:
            ancestor = latest.get(parent.as_posix())
            if ancestor and ancestor['type'] != '5':
                raise ValueError('Archive path traverses a non-directory: ' + name)
        if row['type'] == '1':
            raise ValueError('Unresolved hard link: ' + name)

CHUNK = 16 * 1024**2
SCHEMA = 'obd-history-v1'


def encoded(value):
    return (json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False) + '\n').encode()


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def safe_name(name):
    path = PurePosixPath(name)
    if path.is_absolute() or '..' in path.parts or '\x00' in name:
        raise ValueError('Unsafe archive member: ' + repr(name))
    return path.as_posix()


class HistoryStore:
    """One regional immutable history store, or a local directory for round trips.

    The SQLite cache is local acceleration only. Every inserted blob is read back
    before its cache entry commits. A fresh verifier ignores the cache entirely.
    """

    def __init__(self, root=None, *, s3=None, bucket=None, cache=None):
        self.root = Path(root) if root else None
        self.s3, self.bucket = s3, bucket
        if bool(self.root) == bool(bucket):
            raise ValueError('Select exactly one local or S3 history store')
        self.cache = sqlite3.connect(cache or ':memory:')
        self.cache.execute('CREATE TABLE IF NOT EXISTS blobs (sha TEXT PRIMARY KEY, size INTEGER NOT NULL)')
        self.cache.execute('CREATE TABLE IF NOT EXISTS identity (name TEXT PRIMARY KEY)')
        identity = str(self.root.resolve()) if self.root else bucket
        saved = self.cache.execute('SELECT name FROM identity').fetchone()
        if saved and saved[0] != identity:
            raise ValueError('History cache belongs to another store')
        self.cache.execute('INSERT OR IGNORE INTO identity VALUES (?)', (identity,))
        self.cache.execute('CREATE TABLE IF NOT EXISTS generation (value TEXT PRIMARY KEY)')
        if self.s3:
            from botocore.exceptions import ClientError
            try:
                generation = self.read('policy/blob-generation').decode()
            except ClientError as exc:
                if exc.response['Error']['Code'] not in ('NoSuchKey', '404'):
                    raise
                generation = 'initial'
            saved_generation = self.cache.execute('SELECT value FROM generation').fetchone()
            if saved_generation != (generation,):
                self.cache.execute('DELETE FROM blobs')
                self.cache.execute('DELETE FROM generation')
                self.cache.execute('INSERT INTO generation VALUES (?)', (generation,))
        self.cache.commit()
        self.uploaded = 0

    def read(self, key):
        safe_name(key)
        if self.root:
            return (self.root / key).read_bytes()
        with self.s3.get_object(Bucket=self.bucket, Key=key)['Body'] as body:
            return body.read()

    def write(self, key, data):
        safe_name(key)
        if self.root:
            path = self.root / key
            path.parent.mkdir(parents=True, exist_ok=True)
            try:
                with path.open('xb') as dest:
                    dest.write(data)
            except FileExistsError:
                pass
        else:
            from botocore.exceptions import ClientError
            try:
                self.s3.put_object(Bucket=self.bucket, Key=key, Body=data,
                                   IfNoneMatch='*', Metadata={'sha256': sha256(data)})
            except ClientError as exc:
                if exc.response['Error']['Code'] not in ('PreconditionFailed', '412'):
                    raise
        observed = self.read(key)
        equivalent = observed == data or (key.endswith('.gz') and
                     gzip.decompress(observed) == gzip.decompress(data))
        if not equivalent:
            raise ValueError('Immutable archive readback mismatch: ' + key)

    def blob(self, data):
        digest = sha256(data)
        row = self.cache.execute('SELECT size FROM blobs WHERE sha=?', (digest,)).fetchone()
        if row:
            if row[0] != len(data):
                raise ValueError('Content-address cache size mismatch')
            return digest
        packed = gzip.compress(data, compresslevel=6, mtime=0)
        key = 'blobs/' + digest[:2] + '/' + digest + '.gz'
        self.write(key, packed)
        self.uploaded += len(packed)
        self.cache.execute('INSERT INTO blobs VALUES (?, ?)', (digest, len(data)))
        self.cache.commit()
        return digest

    def read_blob(self, digest):
        if len(digest) != 64 or any(c not in '0123456789abcdef' for c in digest):
            raise ValueError('Invalid content digest')
        data = gzip.decompress(self.read('blobs/' + digest[:2] + '/' + digest + '.gz'))
        if sha256(data) != digest:
            raise ValueError('Corrupt history blob: ' + digest)
        return data

    def close(self):
        self.cache.close()


class HashedReader:
    def __init__(self, source):
        self.source, self.digest, self.size = source, hashlib.sha256(), 0

    def read(self, size=-1):
        data = self.source.read(size)
        self.digest.update(data)
        self.size += len(data)
        return data


def capture(source, store, origin, *, expected_sha256=None):
    """Keep tar member order/metadata and every regular-file byte, deduplicated.

    Duplicate names and links stay explicit in the manifest. Source compressed
    hash binds that manifest to the original receipt without claiming that a
    reserialized tar has the same compressed bytes.
    """
    source = HashedReader(source)
    rows = []
    previous = {}
    with tarfile.open(fileobj=source, mode='r|gz') as archive:
        for member in archive:
            name = safe_name(member.name)
            if not (member.isfile() or member.isdir() or member.issym() or member.islnk()):
                raise ValueError('Unsupported tar member; retain original: ' + name)
            if member.islnk():
                safe_name(member.linkname)
            row = member.get_info()
            row.update(name=name, type=member.type.decode('ascii'), pax_headers=member.pax_headers)
            if member.islnk():
                target = previous.get(safe_name(member.linkname))
                if not target or 'chunks' not in target:
                    raise ValueError('Forward or unresolved hard link; retain original: ' + name)
                row.update(type='0', original_type='1', size=target['size'],
                           sha256=target['sha256'], chunks=target['chunks'])
            if member.isfile():
                digest, chunks, size = hashlib.sha256(), [], 0
                with archive.extractfile(member) as data:
                    while part := data.read(CHUNK):
                        digest.update(part)
                        size += len(part)
                        chunks.append(store.blob(part))
                if size != member.size:
                    raise ValueError('Truncated tar member: ' + name)
                row.update(sha256=digest.hexdigest(), chunks=chunks)
            rows.append(row)
            previous[name] = row
    # Include gzip trailer and any remaining padding in the original-byte hash.
    while source.read(CHUNK):
        pass
    digest = source.digest.hexdigest()
    if expected_sha256 and expected_sha256 != digest:
        raise ValueError('Original archive checksum mismatch')
    validate_members(rows)
    result = dict(schema=SCHEMA, origin=origin, original_sha256=digest,
                  original_bytes=source.size, members=rows, compacted=False)
    payload = encoded(result)
    key = 'manifests/' + sha256(payload) + '.json.gz'
    store.write(key, gzip.compress(payload, compresslevel=6, mtime=0))
    return dict(key=key, sha256=sha256(payload), original_sha256=digest,
                original_bytes=source.size, members=len(rows))


def manifest(store, ref):
    payload = gzip.decompress(store.read(ref['key']))
    if sha256(payload) != ref['sha256']:
        raise ValueError('History manifest checksum mismatch')
    result = json.loads(payload)
    if result['schema'] != SCHEMA:
        raise ValueError('Unknown history schema')
    return result


def file_bytes(store, row):
    digest, size = hashlib.sha256(), 0
    for chunk in row['chunks']:
        part = store.read_blob(chunk)
        digest.update(part)
        size += len(part)
        yield part
    if size != row['size'] or digest.hexdigest() != row['sha256']:
        raise ValueError('Reconstructed file checksum mismatch: ' + row['name'])


def verify(store, ref):
    """Independent readback, including all logical files; no local-cache trust."""
    data = manifest(store, ref)
    count = 0
    for row in data['members']:
        safe_name(row['name'])
        if 'chunks' in row:
            for _ in file_bytes(store, row):
                pass
            count += 1
    return dict(files=count, members=len(data['members']), original_sha256=data['original_sha256'])


def verify_capture(store, ref):
    """Verify a new manifest against independently read-back immutable chunks.

    capture hashes original files while reading them. blob() reads each new
    content object back before recording it. Repeated contents need no repeated
    transfer: the manifest's ordered hashes bind those same verified bytes.
    Full verify()/restore() remain available for independent recovery exercises.
    """
    data = manifest(store, ref)
    files = 0
    for row in data['members']:
        if 'chunks' not in row:
            continue
        size = 0
        for digest in row['chunks']:
            found = store.cache.execute('SELECT size FROM blobs WHERE sha=?', (digest,)).fetchone()
            if not found:
                part = store.read_blob(digest)
                found = (len(part),)
                store.cache.execute('INSERT INTO blobs VALUES (?, ?)', (digest, len(part)))
            size += found[0]
        if size != row['size']:
            raise ValueError('Manifest chunk sizes differ from original file')
        if not row['chunks'] and row['sha256'] != sha256(b''):
            raise ValueError('Invalid empty-file digest')
        if len(row['chunks']) == 1 and row['chunks'][0] != row['sha256']:
            raise ValueError('Single-chunk file checksum mismatch')
        files += 1
    store.cache.commit()
    return dict(files=files, members=len(data['members']), original_sha256=data['original_sha256'],
                method='original-file SHA256s, readback of each unique immutable chunk, manifest readback')


def restore(store, ref, destination):
    """Restore into a new directory; never follow archived links or share inodes."""
    root = Path(destination)
    root.mkdir(parents=True, exist_ok=False)
    data = manifest(store, ref)
    validate_members(data['members'])
    latest = {safe_name(row['name']): row for row in data['members']}
    links = {name for name, row in latest.items() if row['type'] in ('1', '2')}
    for name in latest:
        if any(p.as_posix() in links for p in PurePosixPath(name).parents):
            raise ValueError('Archive path traverses a link: ' + name)
    for name, row in latest.items():
        path = root / name
        if 'chunks' in row:
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open('xb') as out:
                for part in file_bytes(store, row):
                    out.write(part)
            path.chmod(row['mode'] & 0o777)
            import os
            os.utime(path, (row['mtime'], row['mtime']))
        elif row['type'] == '5':
            path.mkdir(parents=True, exist_ok=True)
    for name in links:
        row, path = latest[name], root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        if row['type'] == '1':
            target = safe_name(row['linkname'])
            if target not in latest or 'chunks' not in latest[target]:
                raise ValueError('Unresolved hard link: ' + name)
            shutil.copyfile(root / target, path)
        else:
            # Preserve the link itself only, after all file writes are complete.
            path.symlink_to(row['linkname'])
    return dict(files=len(latest), original_sha256=data['original_sha256'])
