"""SSM Automation handlers: finish one frozen deployment independently of its hosts.

This file is embedded into a run-specific Automation document. No agent code runs here.
"""
import hashlib
import ctypes
import ctypes.util
import json
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlparse

import boto3
from botocore.exceptions import ClientError


class _SHA256Context(ctypes.Structure):
    # Public OpenSSL SHA256_CTX layout; checkpoint only the eight chaining words.
    _fields_ = [('h', ctypes.c_uint32 * 8), ('Nl', ctypes.c_uint32),
                ('Nh', ctypes.c_uint32), ('data', ctypes.c_uint32 * 16),
                ('num', ctypes.c_uint), ('md_len', ctypes.c_uint)]


class _ContinuedSHA256:
    def __init__(self, checkpoint=None):
        library = ctypes.util.find_library('crypto')
        if not library:
            raise ValueError('OpenSSL SHA256 continuation unavailable')
        self.lib = ctypes.CDLL(library)
        for name, args in (('SHA256_Init', [ctypes.c_void_p]),
                           ('SHA256_Update', [ctypes.c_void_p, ctypes.c_void_p, ctypes.c_size_t]),
                           ('SHA256_Final', [ctypes.c_void_p, ctypes.c_void_p])):
            function = getattr(self.lib, name)
            function.argtypes, function.restype = args, ctypes.c_int
        self.context = _SHA256Context()
        if self.lib.SHA256_Init(ctypes.byref(self.context)) != 1:
            raise ValueError('OpenSSL SHA256 initialization failed')
        if checkpoint:
            offset, words = checkpoint['offset'], checkpoint['words']
            if (type(offset) is not int or offset < 0 or offset % 64
                    or len(words) != 8 or any(type(w) is not int or not 0 <= w < 2**32 for w in words)):
                raise ValueError('Invalid aligned SHA256 checkpoint')
            self.context.h[:] = words
            self.context.Nl, self.context.Nh = (offset * 8) & 0xffffffff, (offset * 8) >> 32

    def update(self, data):
        if self.lib.SHA256_Update(ctypes.byref(self.context), data, len(data)) != 1:
            raise ValueError('OpenSSL SHA256 update failed')

    def hexdigest(self):
        result = ctypes.create_string_buffer(32)
        if self.lib.SHA256_Final(result, ctypes.byref(self.context)) != 1:
            raise ValueError('OpenSSL SHA256 finalization failed')
        return result.raw.hex()


def archive_digest(s3, bucket, key, *, segment=None, checkpoint=None, segment_bytes=16 * 1024**3):
    """Read every byte in bounded parallel ranges, hashing in exact object order."""
    head = s3.head_object(Bucket=bucket, Key=key)
    size, etag = head['ContentLength'], head['ETag']
    block = 16 * 1024**2
    start, end = 0, size
    if segment is not None:
        if type(segment) is not int or segment not in range(3):
            raise ValueError('Invalid workspace verification segment')
        if type(segment_bytes) is not int or segment_bytes <= 0 or segment_bytes % 64:
            raise ValueError('Segment size must preserve SHA256 block alignment')
        start, end = min(segment * segment_bytes, size), min((segment + 1) * segment_bytes, size)
        if segment == 0:
            if checkpoint is not None:
                raise ValueError('First segment cannot import a checkpoint')
        elif (not checkpoint or any(checkpoint.get(k) != v for k, v in
              dict(bucket=bucket, key=key, size=size, etag=etag, offset=start).items())):
            raise ValueError('Workspace checkpoint object or contiguous offset changed')
        # Confirm this runtime's native ABI and cross-invocation continuation.
        control = _ContinuedSHA256(); control.update(b'a' * 64)
        resumed = _ContinuedSHA256(dict(offset=64, words=list(control.context.h)))
        resumed.update(b'continuation')
        if resumed.hexdigest() != hashlib.sha256(b'a' * 64 + b'continuation').hexdigest():
            raise ValueError('SHA256 continuation runtime self-check failed')
        if checkpoint and checkpoint.get('sha256'):
            if start != size:
                raise ValueError('Premature completed workspace checkpoint')
            return checkpoint
    ranges = iter((offset, min(offset + block, end) - 1) for offset in range(start, end, block))

    def fetch(bounds):
        start, end = bounds
        response = s3.get_object(Bucket=bucket, Key=key, IfMatch=etag,
                                 Range=f'bytes={start}-{end}')
        with response['Body'] as body:
            data = body.read(end - start + 2)
        if (response.get('ContentRange') != f'bytes {start}-{end}/{size}'
                or response['ContentLength'] != end - start + 1
                or len(data) != end - start + 1):
            raise ValueError('Archive range readback is incomplete')
        return data

    digest = hashlib.sha256() if segment is None else _ContinuedSHA256(checkpoint)
    with ThreadPoolExecutor(max_workers=8) as pool:
        pending = deque()
        for _ in range(8):
            bounds = next(ranges, None)
            if bounds is not None:
                pending.append(pool.submit(fetch, bounds))
        while pending:
            data = pending.popleft().result()
            bounds = next(ranges, None)
            if bounds is not None:
                pending.append(pool.submit(fetch, bounds))
            digest.update(data)
    after = s3.head_object(Bucket=bucket, Key=key)
    if (after['ContentLength'], after['ETag']) != (size, etag):
        raise ValueError('Archive changed during independent readback')
    if segment is None:
        return digest.hexdigest()
    result = dict(bucket=bucket, key=key, size=size, etag=etag, offset=end)
    if end == size:
        result['sha256'] = digest.hexdigest()
    else:
        result['words'] = list(digest.context.h)
    return result


def probe(event, context):
    """Read-only live adoption check; never stops or deletes anything."""
    with boto3.client('s3').get_object(Bucket=event['bucket'],Key=event['prefix']+'/probe.json')['Body'] as body:
        if json.loads(body.read())['id'] != event['id']:
            raise ValueError('Probe ownership mismatch')
    stack=boto3.client('cloudformation').describe_stacks(StackName=event['stack'])['Stacks'][0]
    hosts=boto3.client('ec2').describe_instances(InstanceIds=[event['worker'],event['controller']])
    if stack['StackStatus'] != 'CREATE_COMPLETE':raise ValueError('Existing stack is not ready')
    if any(i['State']['Name']!='running' for r in hosts['Reservations'] for i in r['Instances']):
        raise ValueError('Adoption requires the current running hosts')
    return {'ready':True,'id':event['id']}


def read(event):
    s3 = boto3.client('s3')
    body = s3.get_object(Bucket=event['bucket'], Key=event['manifest'])['Body']
    with body:
        state = json.loads(body.read())
    if state['lifecycle']['id'] != event['id'] or state['plan']['thread'] != event['thread']:
        raise ValueError('Finalizer ownership mismatch')
    if state['finish_mode'] not in ('cleanup', 'incomplete', 'retain', 'deferred', 'evaluations'):
        raise ValueError('Invalid finalization mode')
    return s3, state


def verify(event, context):
    s3, state = read(event)
    if state['finish_mode'] in ('cleanup', 'incomplete', 'deferred', 'evaluations'):
        count = 4
        if state['finish_mode'] == 'deferred':
            if (not state.get('portable_evaluation') or state.get('outcome') != 'design_complete_evaluation_pending'
                    or state['evaluation_result'] != {'status': 'pending', 'archive': state['evaluation_request']}
                    or state['verified_archives'] != [state['design_result']['archive'], state['evaluation_request'],
                                                      state['workspace_archive'], state['controller_archive']]):
                raise ValueError('Deferred cleanup requires a frozen handoff and completed design')
            ref = state['evaluation_request']
            uri = urlparse(ref['artifact'])
            with s3.get_object(Bucket=uri.netloc, Key=uri.path.lstrip('/'))['Body'] as body:
                request = json.loads(body.read())
            if request['submission'] != state['design_result']['archive'] or request['campaign'] != event['thread']:
                raise ValueError('Deferred request belongs to another submission')
            for ref in (request['inputs'], request['provenance']['source_archive']):
                inputs = urlparse(ref['artifact'])
                if inputs.netloc != event['bucket'] or archive_digest(s3, inputs.netloc, inputs.path.lstrip('/')) != ref['sha256']:
                    raise ValueError('Deferred target/source inputs are not durable')
        if state['finish_mode'] == 'evaluations':
            count = 4 + 2 * len(state['evaluation_entries']) + (not bool(state['plan'].get('evaluation_queue')))
            if (not state.get('portable_evaluation') or state['evaluation_result'].get('status') != 'finished'
                    or state['verified_archives'] != [*state['evaluation_archives'], state['workspace_archive'], state['controller_archive']]):
                raise ValueError('Evaluation cleanup requires all queued results and archives')
            results = state['evaluation_result']['results']
            if set(results) != {e['request']['id'] for e in state['evaluation_entries']}:
                raise ValueError('Evaluation queue coverage changed')
            expected = [state['evaluation_inputs_archive'], state['evaluation_result']['archive']]
            if not state['plan'].get('evaluation_queue'):
                expected.insert(0, state['design_result']['archive'])
            for entry in state['evaluation_entries']:
                result = results[entry['request']['id']]
                if result['status'] not in ('pending', 'incomplete', 'completed'):
                    raise ValueError('Nonterminal evaluation result')
                checkpoint = None
                if result.get('checkpoint'):
                    ref = result['checkpoint']
                    uri = urlparse(ref['artifact'])
                    if uri.netloc != event['bucket'] or not uri.path.startswith('/jobs/'):
                        raise ValueError('Checkpoint record outside this deployment')
                    with s3.get_object(Bucket=uri.netloc, Key=uri.path.lstrip('/'))['Body'] as body:
                        data = body.read()
                    if hashlib.sha256(data).hexdigest() != ref['sha256']:
                        raise ValueError('Checkpoint record checksum mismatch')
                    checkpoint = json.loads(data)
                    if checkpoint['request_id'] != entry['request']['id'] or not checkpoint.get('quiesced'):
                        raise ValueError('Checkpoint identity/quiescence mismatch')
                if result['status'] != 'pending' and (not checkpoint or not result.get('archive')):
                    raise ValueError('Attempt outputs are not archived')
                expected.extend([result.get('archive') or entry['local_request_ref'],
                                 checkpoint['archive'] if checkpoint else entry['local_request_ref']])
            if expected != state['evaluation_archives']:
                raise ValueError('Evaluation archive list does not match its results')
        if state['finish_mode'] == 'incomplete':
            count = 3
            expected = [state['design_result']['archive'], state['workspace_archive'], state['controller_archive']]
            if (state.get('outcome') != 'cancelled_early'
                    or state.get('evaluation_result') != {'status': 'skipped', 'reason': 'operator_cancelled'}
                    or not state.get('incomplete', {}).get('reason')
                    or state['incomplete'].get('thread') != event['thread']
                    or not state['incomplete'].get('quiesced')
                    or state['verified_archives'] != expected
                    or len({a['artifact'] for a in expected}) != 3):
                raise ValueError('Early cleanup requires explicit cancellation, skipped evaluation and three distinct archives')
        if len(state['verified_archives']) != count:
            raise ValueError('Submission, evaluation, workspace and controller archives are required')
        index = event.get('archive_index')
        if isinstance(index, str) and index.isdecimal():
            index = int(index)
        # Portable documents have enough fixed steps for immediate evaluation;
        # an elected deferred handoff has fewer artifacts, all verified first.
        if (state.get('portable_evaluation') and type(index) is int and count <= index
                < 4 + 2 * len(state['plan'].get('evaluation_queue', [None])) + (not bool(state['plan'].get('evaluation_queue')))):
            return {'mode': state['finish_mode']}
        if index is not None and (type(index) is not int or index not in range(count)):
            raise ValueError('Invalid archive verification index')
        archives = state['verified_archives'] if index is None else [state['verified_archives'][index]]
        for archive in archives:
            location = urlparse(archive['artifact'])
            if location.scheme != 's3' or location.netloc != event['bucket'] or not location.path.startswith('/jobs/'):
                raise ValueError('Archive outside this campaign bucket')
            segment = event.get('archive_segment')
            checkpoint = json.loads(event['checkpoint']) if event.get('checkpoint') else None
            digest = archive_digest(s3, location.netloc, location.path.lstrip('/'),
                                    segment=segment, checkpoint=checkpoint)
            if segment is not None:
                if len(archives) != 1 or index != (1 if state['finish_mode'] == 'incomplete' else 2):
                    raise ValueError('Only the single frozen workspace supports segmented verification')
                if segment == 2 and 'sha256' not in digest:
                    raise ValueError('Workspace exceeds the bounded segmented verification size')
                if digest.get('sha256') and digest['sha256'] != archive['sha256']:
                    raise ValueError('Final archive readback checksum mismatch')
                return {'mode': state['finish_mode'], 'checkpoint': json.dumps(digest)}
            if digest != archive['sha256']:
                raise ValueError('Final archive readback checksum mismatch')
    return {'mode': state['finish_mode']}


def stop(event, context):
    ec2 = boto3.client('ec2')
    for instance in (event['worker'], event['controller']):
        try:
            current = ec2.describe_instances(InstanceIds=[instance])['Reservations'][0]['Instances'][0]
            if current['State']['Name'] in ('pending', 'running'):
                ec2.stop_instances(InstanceIds=[instance])
        except ClientError as exc:
            if exc.response['Error']['Code'] != 'InvalidInstanceID.NotFound':
                raise
    return {'stop_requested': True}


def record(event, context):
    s3, state = read(event)
    ec2 = boto3.client('ec2')
    cpu = ec2.describe_instances(InstanceIds=[event['controller']])['Reservations'][0]['Instances'][0]
    if cpu['State']['Name'] != 'stopped':
        raise ValueError('Controller stop is not confirmed')
    success = event['success']
    if success:
        stack = boto3.client('cloudformation').describe_stacks(StackName=event['stack'])['Stacks'][0]
        if stack['StackStatus'] != 'DELETE_COMPLETE':
            raise ValueError('Campaign stack deletion is not confirmed')
        try:
            ec2.describe_volumes(VolumeIds=[event['volume']])
        except ClientError as exc:
            if exc.response['Error']['Code'] != 'InvalidVolume.NotFound':
                raise
        else:
            raise ValueError('Temporary workspace volume still exists')
        state.update(phase='finished', cleanup_verified=True, finished_at=time.time())
    else:
        # Retain every surviving resource; report failure without claiming a full run.
        try:
            volumes=ec2.describe_volumes(VolumeIds=[event['volume']])['Volumes']
        except ClientError as exc:
            if exc.response['Error']['Code'] != 'InvalidVolume.NotFound':raise
            volumes=[]
        state.update(phase='failed', cleanup_verified=False, recovery_disks_retained=bool(volumes),
                     failure_at=time.time())
    state.update(controller_stopped=True, finalizer_execution=event['execution'])
    if event.get('recovery'):
        state['finalizer_recovery'] = event['recovery']
    execution=boto3.client('ssm').get_automation_execution(AutomationExecutionId=event['execution'])['AutomationExecution']
    state['finalizer_errors']=[dict(step=s['StepName'],status=s['StepStatus'],detail=s.get('FailureMessage','')[-2000:])
                               for s in execution.get('StepExecutions',[]) if s['StepStatus'] in ('Failed','TimedOut','Cancelled')]
    # The independent CPU guard must not stop a later campaign's controller.
    try:
        boto3.client('scheduler').delete_schedule(Name=event['guard'])
    except ClientError as exc:
        if exc.response['Error']['Code'] != 'ResourceNotFoundException':
            raise
    s3.put_object(Bucket=event['bucket'], Key=state['lifecycle']['receipt_key'],
                  Body=(json.dumps(state, indent=2) + '\n').encode(), ContentType='application/json')
    return {'phase': state['phase'], 'controller_stopped': True}
