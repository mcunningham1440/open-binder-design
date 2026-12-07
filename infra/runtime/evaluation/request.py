"""Portable, immutable final-evaluation inputs and conditional ownership records."""
import hashlib
import gzip
import io
import json
import re
import secrets
import tarfile
from urllib.parse import urlparse

from botocore.exceptions import ClientError


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def sha(data):
    return hashlib.sha256(data).hexdigest()


def location(ref):
    uri = urlparse(ref['artifact'])
    if (uri.scheme != 's3' or not uri.netloc or not uri.path.startswith('/jobs/')
            or uri.query or uri.fragment or not re.fullmatch('[a-f0-9]{64}', ref['sha256'])):
        raise ValueError('Expected a hashed S3 jobs artifact')
    return uri.netloc, uri.path.lstrip('/')


def read(s3, ref):
    bucket, key = location(ref)
    from infra.runtime.retained import get_object
    with get_object(s3, Bucket=bucket, Key=key)['Body'] as body:
        data = body.read()
    if sha(data) != ref['sha256']:
        raise ValueError('Evaluation artifact checksum mismatch')
    return data


def put(s3, bucket, prefix, data):
    digest = sha(data)
    ref = {'artifact': f's3://{bucket}/{prefix}/{digest}', 'sha256': digest}
    try:
        s3.put_object(Bucket=bucket, Key=prefix + '/' + digest, Body=data, IfNoneMatch='*')
    except ClientError as exc:
        if exc.response['Error']['Code'] not in ('PreconditionFailed', '412'):
            raise
    if read(s3, ref) != data:
        raise ValueError('Evaluation artifact readback changed')
    return ref


def science(project):
    """Execution placement/configuration may change; scientific code and pins may not."""
    # Post-run archival summaries do not participate in prediction or grading.
    paths = sorted(p for p in (project / 'evaluation').glob('*.py') if p.name != 'screened_retention.py')
    paths += [project / n for n in ('infra/image/build/pins.json', 'infra/image/esmfold2_patch.py',
                                   'infra/image/build/analysis.Dockerfile', 'pyproject.toml')]
    return {str(p.relative_to(project)): sha(p.read_bytes()) for p in paths}


def validate(request):
    from infra.inputs.target import TARGETS
    if request.get('schema') != 1 or request.get('target') not in TARGETS:
        raise ValueError('Unsupported evaluation request')
    if not re.fullmatch('[A-Za-z0-9_-]{1,54}', request['campaign']):
        raise ValueError('Invalid original campaign')
    seeds = request['seeds']
    if (not isinstance(seeds, list) or len(seeds) != 5 or len(set(seeds)) != 5
            or any(type(seed) is not int or not 0 <= seed < 2**32 for seed in seeds)):
        raise ValueError('Evaluation requires five distinct unsigned 32-bit seeds')
    policy = request['policy']
    if (policy['models'] != ['fast', 'full', 'protenix'] or policy.get('seed_count') != 5
            or 'seeds' in policy or type(policy['num_designs']) is not int or policy['num_designs'] < 1
            or type(policy['evaluation_budget_seconds']) is not int or policy['evaluation_budget_seconds'] < 1):
        raise ValueError('Invalid frozen evaluator policy')
    for field in ('submission', 'inputs'):
        location(request[field])
    expected = sha(encoded({k: v for k, v in request.items() if k != 'id'}))
    if request.get('id') != expected:
        raise ValueError('Evaluation request identity changed')
    return request


def create(s3, bucket, plan, submission, project, *, seeds=None, policy=None, provenance=None, runtime=None):
    from infra.inputs.config import evaluation_policy
    from infra.inputs.target import verify
    verify(project / 'targets' / plan['target'], plan['target'])
    policy = evaluation_policy(plan) if policy is None else policy
    target = project / 'targets' / plan['target']
    files = sorted(p for p in target.rglob('*') if p.is_file())
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode='w') as tar:
        for path in files:
            if path.is_symlink():
                raise ValueError('Target package contains a symlink')
            data = path.read_bytes()
            info = tarfile.TarInfo('target/' + path.relative_to(target).as_posix())
            info.size, info.mode, info.mtime = len(data), 0o644, 0
            tar.addfile(info, io.BytesIO(data))
    inputs = put(s3, bucket, 'jobs/evaluation-inputs', gzip.compress(buffer.getvalue(), mtime=0))
    request = dict(schema=1, campaign=plan['thread'], target=plan['target'], submission=submission,
                   policy=policy, seeds=seeds if seeds is not None else secrets.SystemRandom().sample(range(2**32), 5),
                   inputs=inputs, science=science(project), runtime=runtime, provenance=provenance or {})
    request['id'] = sha(encoded(request))
    validate(request)
    return request


def owner_key(request):
    return 'jobs/evaluation-requests/' + request['id'] + '/owner.json'


def ownership(s3, bucket, request):
    try:
        result = s3.get_object(Bucket=bucket, Key=owner_key(request))
    except ClientError as exc:
        if exc.response['Error']['Code'] not in ('NoSuchKey', '404'):
            raise
        return None, None
    with result['Body'] as body:
        return json.loads(body.read()), result['ETag']


def claim(s3, bucket, request, owner, checkpoint=None):
    current, etag = ownership(s3, bucket, request)
    if current and current.get('owner') == owner and current.get('checkpoint') == checkpoint:
        return current
    if current and (current.get('owner') or current.get('checkpoint') != checkpoint):
        raise ValueError('Evaluation already owned or checkpoint is stale; reconcile its prior worker first')
    value = dict(owner=owner, checkpoint=checkpoint, generation=(current or {}).get('generation', 0) + 1)
    s3.put_object(Bucket=bucket, Key=owner_key(request), Body=encoded(value),
                  **({'IfMatch': etag} if etag else {'IfNoneMatch': '*'}))
    return value
