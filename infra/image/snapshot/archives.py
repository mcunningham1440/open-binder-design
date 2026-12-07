"""Verify Docker/OCI image identities against portable image exports."""
import hashlib
import json
from pathlib import Path
import tarfile


def verify(root):
    ids={}
    for sidecar in sorted((Path(root)/'images').glob('*.image-id')):
        expected=sidecar.read_text().strip();archive=sidecar.with_suffix('.tar')
        with tarfile.open(archive) as stream:
            manifest=json.load(stream.extractfile('manifest.json'))
            found={'sha256:'+hashlib.sha256(stream.extractfile(row['Config']).read()).hexdigest() for row in manifest}
            # Docker's containerd store can identify an image by its OCI index,
            # while the classic image store uses the config digest.
            try:index=json.load(stream.extractfile('index.json'))
            except KeyError:index={}
            pending=list(index.get('manifests',[]))
            while pending:
                item=pending.pop();digest=item['digest']
                if digest in found:continue
                data=stream.extractfile('blobs/'+digest.replace(':','/')).read()
                assert 'sha256:'+hashlib.sha256(data).hexdigest()==digest,archive
                found.add(digest);document=json.loads(data)
                pending.extend(document.get('manifests',[]))
            assert expected in found,(archive,expected)
        ids[archive.name]=expected
    assert ids,'No suite image exports found'
    return ids


if __name__=='__main__':
    import argparse
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('root');a=p.parse_args()
    print(json.dumps(verify(a.root),indent=2))
