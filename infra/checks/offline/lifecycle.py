"""Offline lifecycle integration: real runner transitions, S3 bytes and Automation handlers.

All AWS/host transports are intercepted. No model calls, instances or timers are created.
"""
import hashlib
import io
import json
import os
from contextlib import chdir, ExitStack, redirect_stdout
from pathlib import Path
import subprocess
import sys
import tempfile
import tarfile
import time
from infra.runtime import archive as runtime_archive
from types import SimpleNamespace
from unittest.mock import patch

from botocore.exceptions import ClientError

from infra import run
from infra.aws import campaign, lifecycle
from infra.runtime import finish
from infra.runtime.lifecycle import adopt_records
from infra.inputs.config import deployment_dir


def archive_reads(s3, lookup):
    """Intercept S3 headers and conditional ranges for real finalizer handlers."""
    def head(**kw):
        data = lookup(kw)
        return dict(ContentLength=len(data), ETag=hashlib.sha256(data).hexdigest())
    def get(**kw):
        data = lookup(kw)
        response = dict(Body=io.BytesIO(data), ContentLength=len(data))
        if 'Range' in kw:
            assert kw['IfMatch'] == hashlib.sha256(data).hexdigest()
            start, end = map(int, kw['Range'].removeprefix('bytes=').split('-'))
            response.update(Body=io.BytesIO(data[start:end+1]), ContentLength=end-start+1,
                            ContentRange=f'bytes {start}-{end}/{len(data)}')
        return response
    s3.head_object, s3.get_object = head, get


def adoption(deployment=None):
    """Acquire through real CFN orchestration, then hand off through the real install script."""
    from infra.checks.offline.acquisition import scenario, saved_run
    plan = run.load_plan()
    if deployment:
        plan['deployment'] = deployment
    else:
        plan.pop('deployment', None)
    with scenario({'type':'on_demand'}, plan) as cloud, tempfile.TemporaryDirectory() as remote:
        owner=dict(id='control',owner='aws',controller='cpu',bucket='control',prefix='jobs/control',
            document='control',document_version='1',receipt_key='jobs/control/receipt.json',status_key='jobs/control/status.json')
        commands=[]
        waits=[]
        def send(instance,script,timeout):
            commands.append(script)
            # Execute the actual handoff's record transfer against an isolated controller filesystem.
            assert '/opt/open-binder-design/venv/bin/python - ' in script
            code=script.split(" - <<'STATE'\n",1)[1].split('\nSTATE',1)[0]
            intercepted = ('import boto3,io,socket\nfrom types import SimpleNamespace\n'
                'def forbidden(*args, **kwargs):\n    raise AssertionError("Offline child network forbidden")\n'
                'socket.socket.connect=socket.socket.connect_ex=socket.getaddrinfo=forbidden\n'
                'objects=' + repr(cloud.objects) + '\n'
                'boto3.client=lambda *a,**k: SimpleNamespace(get_object=lambda **kw: '
                '{"Body":io.BytesIO(objects[kw["Bucket"],kw["Key"]])})\n')
            subprocess.run([sys.executable,'-c',intercepted+code],cwd=remote,
                env={**os.environ,'PYTHONPATH':str(campaign.ROOT)},check=True)
            return 'saved-handoff-command'
        def wait(instance,cid):
            waits.append(cid)
            if len(waits)==1:raise TimeoutError('Lost local connection after AWS adoption')
        with patch.object(lifecycle,'provision',return_value=owner),patch.object(lifecycle,'probe') as probe, \
                patch.object(campaign,'send',side_effect=send),patch.object(campaign,'await_command',side_effect=wait):
            run.configure('snap-00000000000000001')
            state=saved_run()
            run.advance_local(state, acquire_only=True)
            assert state['phase']=='acquired' and len(cloud.creates)==1 and cloud.restores==1
            assert not commands and not probe.called and 'lifecycle' not in state
            try:run.advance_local(state)
            except TimeoutError:pass
            else:raise AssertionError('Expected interrupted handoff observation')
            assert len(cloud.creates)==1 and cloud.restores==1 and len(commands)==1
            state=saved_run()
            assert state['lifecycle']['handoff_command']=='saved-handoff-command'
            run.handoff(state)
            assert state['lifecycle']['handoff']=='active' and waits==['saved-handoff-command']*2
            assert len(commands)==1 and probe.call_count==1
            # A repeated record-transfer request must preserve newer controller state.
            path=deployment_dir(state['plan'], Path(remote))/'shakeout.json'
            hosted=json.loads(path.read_text());hosted['phase']='evaluation';path.write_text(json.dumps(hosted))
            send('cpu',commands[0],120)
            assert json.loads(path.read_text())['phase']=='evaluation'
            altered=json.loads(json.dumps(state))
            altered['tracing_project']['name']='another-campaign-project'
            with chdir(remote):
                try:adopt_records({'shakeout.json':altered,'campaign.json':json.loads(campaign.STATE.read_text())})
                except ValueError:pass
                else:raise AssertionError('Hosted tracing project identity changed')
            assert json.loads(path.read_text())['tracing_project']==state['tracing_project']
            # An uncertain SendCommand response is adopted through cloud evidence, never resent.
            state['lifecycle'].pop('handoff_command');state['lifecycle']['handoff']='pending'
            with patch.object(lifecycle,'cloud_status',return_value={'state':hosted}):
                run.handoff(state)
            assert len(commands)==2
            # A future run can adopt this retained host only after a verified terminal receipt.
            new=json.loads(json.dumps(state));new['lifecycle']['id']='next-owner'
            records={'shakeout.json':new,'campaign.json':json.loads(campaign.STATE.read_text())}
            receipt={**hosted,'phase':'failed','cleanup_verified':False,'controller_stopped':True}
            s3=SimpleNamespace(get_object=lambda **kw:{'Body':io.BytesIO(json.dumps(receipt).encode())})
            before=path.read_bytes()
            with chdir(remote),patch('boto3.client',return_value=s3):
                try:adopt_records(records)
                except ValueError:pass
                else:raise AssertionError('Unresolved predecessor was overwritten')
                assert path.read_bytes()==before
                receipt.update(phase='finished',cleanup_verified=True)
                adopt_records(records)
            assert json.loads(path.read_text())['lifecycle']['id']=='next-owner'
            assert (path.parent/'history/completed-control/receipt.json').exists()
    print('Offline automatic acquisition/handoff passed: saved-command recovery, cloud adoption and no hosted-state rollback.')


def cancellation():
    """Exercise the actual hosted CLI dispatch and persisted cancellation/finalizer state."""
    plan=run.load_plan()
    owner=dict(id='cancel-control',owner='aws',bucket='control',prefix='jobs/cancel',
        document='control',document_version='1',receipt_key='jobs/cancel/receipt.json',status_key='jobs/cancel/status.json')
    requests=[]
    s3=SimpleNamespace(get_object=lambda **kw:{'Body':io.BytesIO(b'{"requested":true}')},
        put_object=lambda **kw:requests.append(kw))
    ssm=SimpleNamespace(start_automation_execution=lambda **kw:{'AutomationExecutionId':'cancel-execution'})
    with tempfile.TemporaryDirectory() as tmp,patch.object(run,'ROOT',Path(tmp)), \
            patch.object(run,'STATE',None,create=True),patch.object(run,'HOSTED',False), \
            patch.object(run,'plan',plan,create=True),patch.object(campaign,'base',{},create=True), \
            patch.object(campaign,'state',{},create=True),patch.object(campaign,'initialize',return_value=({'Account':plan['account']},{})), \
            patch.object(campaign.infra,'aws',side_effect=lambda service:{'s3':s3,'ssm':ssm}[service]), \
            patch.object(campaign,'up',side_effect=AssertionError('Hosted mode cannot acquire')), \
            patch.object(sys,'argv',['infra/run.py','advance','--hosted']):
        path=deployment_dir(plan, Path(tmp))/'shakeout.json'
        path.parent.mkdir(parents=True)
        state=dict(phase='search',plan=plan,plan_sha256=run.fingerprint(plan),lifecycle=owner)
        path.write_text(json.dumps(state))
        run.main()
        after=json.loads(path.read_text())
        assert after['phase']=='finalizing' and after['finish_mode']=='retain'
        assert after['finalizer_execution']=='cancel-execution'
        assert any(r['Key']=='jobs/cancel/finish-retain.json' for r in requests)
    print('Offline hosted cancellation passed: canonical CLI requests retained-resource finalization without acquisition.')


def readiness_adoption():
    """A retained unstarted run needs verified archives and the same resources/guard."""
    plan=run.load_plan()
    old=dict(phase='finalizing',plan=plan,plan_sha256='failed-source',
        lifecycle={'id':'failed-owner','bucket':'control','receipt_key':'jobs/failed/receipt.json'})
    receipt={**old,'phase':'failed','finish_mode':'retain','controller_stopped':True,
             'recovery_disks_retained':True}
    infra=dict(deadline='2099-01-01T00:00:00',outputs={'InstanceId':'same-worker'},
               gpu_source=plan['gpu_source'],capacity_block={'id':'same-reservation'})
    new={**old,'phase':'acquired','plan_sha256':run.fingerprint(plan),
        'lifecycle':{'id':'recovered-owner'},'readiness_recovery':dict(previous=old['lifecycle'],
            previous_fingerprint=old['plan_sha256'],controller_archive={'verified':True},
            workspace_archive={'verified':True})}
    records={'shakeout.json':new,'campaign.json':infra}
    s3=SimpleNamespace(get_object=lambda **kw:{'Body':io.BytesIO(json.dumps(receipt).encode())})
    with tempfile.TemporaryDirectory() as tmp,chdir(tmp),patch('boto3.client',return_value=s3):
        folder=deployment_dir(plan, Path('.'));folder.mkdir(parents=True)
        target=folder/'shakeout.json';target.write_text(json.dumps(old))
        (folder/'campaign.json').write_text(json.dumps(infra))
        timer=Path('.open-binder-design/timers')/(plan['thread']+'.json');timer.parent.mkdir();timer.write_text('{}')
        before=target.read_bytes()
        try:adopt_records(records)
        except ValueError:pass
        else:raise AssertionError('Readiness recovery must not reset an existing timer')
        assert target.read_bytes()==before;timer.unlink()
        altered={**records,'campaign.json':{**infra,'deadline':'2099-02-01T00:00:00'}}
        try:adopt_records(altered)
        except ValueError:pass
        else:raise AssertionError('Recovery extended the infrastructure deadline')
        assert target.read_bytes()==before
        adopt_records(records)
        assert json.loads(target.read_text())['lifecycle']['id']=='recovered-owner'
        history=folder/'history/readiness-failed-failed-owner'
        assert json.loads((history/'receipt.json').read_text())==receipt
        assert (history/'shakeout.json').read_bytes()==before
        assert not timer.exists()
    print('Offline retained-readiness adoption passed: preserved failure, same resources/guard, existing-timer rejection.')


def archives(folder):
    from infra.runtime import sandbox
    from infra.runtime.evaluation import transfer as evaluation_transfer
    project, assets = folder / 'archive-project', folder / 'archive-models'
    state = project / '.open-binder-design'; state.mkdir(parents=True)
    (state / 'aws.json').write_text(json.dumps({'Region': 'us-west-2', 'Bucket': 'offline'}))
    (state / 'readiness-control.json').write_text('{"passed":true}')
    (state / 'models').mkdir()
    (state / 'models/control.json').write_text('{"model":"control","region":"control"}')
    (assets / 'campaigns/workspaces/control').mkdir(parents=True)
    (assets / 'campaigns/workspaces/control/result').write_text('control result')
    payload = assets / 'campaigns/workspaces/control/payload'
    payload.write_bytes(b'archive streaming control\n' * 400000)
    (assets / 'campaigns/workspaces/control/link').symlink_to('result')
    outputs = assets / 'campaigns/workspaces/control/outputs'
    outputs.mkdir()
    (outputs / 'binders.csv').write_text('binder_sequence,design_method,target_region,confidence,complex_pdb\n')
    (outputs / 'report.md').write_text('Labelled archive integration control')
    (outputs / 'pose.pdb').write_text('REMARK archive integration control\n')
    import sqlite3
    with sqlite3.connect(assets / 'campaigns/state.sqlite') as db:
        db.execute('CREATE TABLE evidence(value TEXT)')
        db.execute("INSERT INTO evidence VALUES('durable queue control')")
    (assets / 'suite/validation/control/1').mkdir(parents=True)
    (assets / 'suite/validation/control/1/validation.json').write_text('{"passed":true}')
    (assets / 'suite/campaign-ready.json').write_text('{"schema":2}')
    mapping = {'/opt/open-binder-design/project': project, '/opt/open-binder-design-models/campaigns': assets / 'campaigns'}
    blobs = {}
    uploads, fail_upload = [], [True]
    def upload(name, bucket, key):
        blobs[key] = Path(name).read_bytes(); uploads.append(key)
        if fail_upload[0]:
            fail_upload[0] = False
            raise OSError('Offline lost upload acknowledgement')
    s3 = SimpleNamespace(upload_file=upload,
                         get_object=lambda **kw: {'Body': io.BytesIO(blobs[kw['Key']])})
    with patch.object(runtime_archive, 'Path', side_effect=lambda value: mapping.get(str(value), Path(value))), \
            patch.object(runtime_archive.boto3, 'client', return_value=s3), \
            patch.dict(os.environ, {'COPYFILE_DISABLE': '1'}), \
            patch.object(sandbox, 'ROOT', assets / 'campaigns'), \
            patch.object(sandbox, 'SETTINGS', {'Region': 'us-west-2', 'Bucket': 'offline'}, create=True), \
            patch.object(sandbox, 'docker', return_value=SimpleNamespace(returncode=0)) as docker_calls:
        sandbox.initialize_state()
        with sandbox.database() as db:
            for thread in ('control', 'eval-control', 'legacy-control', 'linked-control'):
                db.execute('INSERT INTO campaigns VALUES(?,?,?,?)', (thread, 100, 100, 200))
        try:
            sandbox.finalize('control', archive_scope='unknown')
        except ValueError: pass
        else: raise AssertionError('Unknown archive scope was accepted')
        try:
            sandbox.dispatch('finalize', {'thread_id': 'control', 'archive_scope': 'submission'})
        except OSError: pass
        else: raise AssertionError('Expected the intercepted upload interruption')
        # A restart and a legacy caller retain the originally frozen scope/bytes.
        sandbox.initialize_state()
        submission = sandbox.finalize('control')
        assert submission['archive_scope'] == 'submission' and uploads[0] == uploads[1]
        assert sandbox.finalize('control', archive_scope='submission') == submission and len(uploads) == 2
        assert sum(c.args == ('rm', '-f', sandbox.audit_name('control'))
                   for c in docker_calls.call_args_list) == 3, 'Finalize/retry/cached archive must remove the audit'
        restored = folder / 'restored-submission'
        evaluation_transfer.extract(s3, submission, restored, {'outputs'})
        files = {p.relative_to(restored).as_posix(): p.read_bytes() for p in restored.rglob('*') if p.is_file()}
        assert files == {'outputs/' + p.name: p.read_bytes() for p in outputs.iterdir()}
        with tarfile.open(fileobj=io.BytesIO(blobs[uploads[0]]), mode='r:gz') as frozen:
            assert all(name == './outputs' or name.startswith('./outputs/') for name in frozen.getnames())
        # Evaluation and pre-upgrade pending archives retain their full contents.
        for thread in ('eval-control', 'legacy-control'):
            work = sandbox.workspace(thread); work.mkdir()
            (work / 'predictions.json').write_text('{"labelled_control":true}')
            pending = sandbox.ROOT / 'finals' / (thread + '.tar.gz')
            if thread == 'legacy-control':
                runtime_archive.compressed_tar(pending, ['-C', str(work), '.'], verify=True)
                original = pending.read_bytes()
            result = sandbox.finalize(thread, archive_scope='submission' if thread == 'legacy-control' else 'workspace')
            assert result['archive_scope'] == 'workspace'
            if thread == 'legacy-control': assert pending.read_bytes() == original
            with tarfile.open(pending, mode='r:gz') as frozen:
                assert frozen.extractfile('./predictions.json').read() == (work / 'predictions.json').read_bytes()
            if thread == 'legacy-control':
                legacy_receipt = {k: v for k, v in result.items() if k != 'archive_scope'}
                with sandbox.database() as db:
                    db.execute('UPDATE finals SET result=?,archive_scope=NULL WHERE thread=?',
                               (json.dumps(legacy_receipt), thread))
                assert sandbox.finalize(thread, archive_scope='submission') == legacy_receipt
        # Submission selection must never follow an agent symlink outside its workspace.
        linked = sandbox.workspace('linked-control'); linked.mkdir()
        (linked / 'outputs').symlink_to(outputs, target_is_directory=True)
        linked_result = sandbox.finalize('linked-control', archive_scope='submission')
        with tarfile.open(sandbox.ROOT / 'finals/linked-control.tar.gz', mode='r:gz') as frozen:
            assert len(frozen.getmembers()) == 1 and frozen.getmember('./outputs').issym()
        try: evaluation_transfer.extract(s3, linked_result, folder / 'linked-restore', {'outputs'})
        except ValueError: pass
        else: raise AssertionError('Linked submission outputs were accepted')
        for controller, required in [(False, 'suite/validation/control/1/validation.json'),
                                     (True, 'readiness-control.json')]:
            receipt = runtime_archive.archive(controller=controller, verify=True)
            assert receipt['verified']
            key = receipt['artifact'].split('s3://offline/', 1)[1]
            with tarfile.open(fileobj=io.BytesIO(blobs[key]), mode='r:gz') as archive:
                assert required in archive.getnames()
                if controller:
                    assert archive.extractfile('models/control.json').read() == (state / 'models/control.json').read_bytes()
                if not controller:
                    assert not any(name == 'finals' or name.startswith('finals/') for name in archive.getnames())
                    assert archive.extractfile('workspaces/control/payload').read() == payload.read_bytes()
                    assert archive.extractfile('workspaces/control/outputs/binders.csv').read() == (outputs / 'binders.csv').read_bytes()
                    assert archive.getmember('workspaces/control/link').issym()
                    database = folder / 'restored-state.sqlite'
                    database.write_bytes(archive.extractfile('state.sqlite').read())
                    with sqlite3.connect(database) as db:
                        assert db.execute('SELECT value FROM evidence').fetchone()[0] == 'durable queue control'
                        assert json.loads(db.execute("SELECT result FROM finals WHERE thread='control'").fetchone()[0]) == submission
                    restored = folder / 'restored-worker'; restored.mkdir()
                    database.replace(restored / 'state.sqlite')
                    before_uploads = len(uploads)
                    with patch.object(sandbox, 'ROOT', restored):
                        sandbox.initialize_state()
                        assert sandbox.finalize('control') == submission
                    assert len(uploads) == before_uploads
        try:
            runtime_archive.compressed_tar(folder / 'missing.tar.gz',
                ['-C', str(folder), 'does-not-exist'], verify=True)
        except RuntimeError:
            pass
        else:
            raise AssertionError('Failed tar input accepted as a final archive')
    print('Offline archives passed: compact submission transfer, full evaluation/legacy archives, retry identity, no nested finals, complete workspace/SQLite/readiness recovery and symlink rejection.')


def timed_out_finalizer_recovery(incomplete=False):
    """Execute recovery against intercepted AWS; no host start or duplicate finalizer."""
    from infra.aws.recovery.finalizer import recover
    plan={'thread':'control','num_designs':1}
    owner=dict(id='control',owner='aws',document='control',document_version='1',role='role',
        bucket='control',prefix='jobs/control',status_key='jobs/control/status.json',
        receipt_key='jobs/control/receipt.json',guard='guard',stack_id='stack',controller='cpu',worker='gpu')
    archive={'artifact':'s3://control/jobs/archive','sha256':'a'*64}
    receipt=dict(phase='failed',finish_mode='cleanup',controller_stopped=True,recovery_disks_retained=True,
        plan=plan,plan_sha256='frozen',lifecycle=owner,finalizer_execution='failed',
        design_result={'archive':archive},workspace_archive=archive,controller_archive=archive,
        verified_archives=[archive]*4,evaluation_result={'archive':archive,'jobs':{
            str(i):{'state':'succeeded'} for i in range(15)},'scores':{'status':'complete',
            'missing_predictions':[],'missing_submission_slots':0,'designs':[{'valid':True}]}})
    execution=dict(AutomationExecutionStatus='Failed',DocumentName='control',DocumentVersion='1',
        StepExecutions=[{'StepName':'Verify','StepStatus':'Failed','FailureMessage':'timed out after 600.0 seconds'}])
    fixed=dict(id='control',thread='control',bucket='control',prefix='jobs/control',worker='gpu',
        controller='cpu',stack='stack',volume='volume',guard='guard')
    mode = 'incomplete' if incomplete else 'cleanup'
    if incomplete:
        receipt.update(finish_mode=mode, outcome='cancelled_early',
            incomplete={'reason':'trajectory control','thread':plan['thread'],'quiesced':True},
            evaluation_result={'status':'skipped','reason':'operator_cancelled'})
        archives = [{**archive,'artifact':archive['artifact']+str(i)} for i in range(3)]
        receipt.update(design_result={'archive':archives[0]},workspace_archive=archives[1],
            controller_archive=archives[2],verified_archives=archives)
    manifest = 'jobs/control/finish-'+mode+'.json'
    count = 3 if incomplete else 4
    old=lifecycle.document(fixed,'role',incomplete=incomplete)
    step=next(s for s in old['mainSteps'] if s['name']=='VerifySubmission')
    step['name']='Verify';step['inputs']['InputPayload'].pop('archive_index')
    documents={'1':old};objects={manifest:json.dumps(receipt).encode()};starts=[]
    def get_document(Name,DocumentVersion):
        version=max(documents,key=int) if DocumentVersion=='$LATEST' else DocumentVersion
        return {'Content':json.dumps(documents[version]),'DocumentVersion':version}
    def update_document(**kw):
        version=str(max(map(int,documents))+1)
        documents[version]=json.loads(kw['Content']);return {'DocumentDescription':{'DocumentVersion':version}}
    observed={'failed':execution}
    ssm=SimpleNamespace(get_document=get_document,update_document=update_document,
        get_automation_execution=lambda **kw:{'AutomationExecution':observed.get(kw['AutomationExecutionId'],{'AutomationExecutionStatus':'InProgress'})},
        start_automation_execution=lambda **kw:(starts.append(kw) or {'AutomationExecutionId':'recovery' if len(starts)==1 else 'segmented'}))
    s3=SimpleNamespace(get_object=lambda **kw:{'Body':io.BytesIO(objects[kw['Key']])},
        put_object=lambda **kw:objects.__setitem__(kw['Key'],kw['Body']))
    ec2=SimpleNamespace(describe_instances=lambda **kw:{'Reservations':[{'Instances':[
        {'InstanceId':i,'State':{'Name':'stopped'}} for i in kw['InstanceIds']]}]})
    for failure_step in (('Verify', 'VerifyWorkspace', 'VerifyWorkspace2', 'VerifyWorkspace3')
                         if incomplete else ('Verify', 'VerifyWorkspace')):
        if failure_step != 'Verify':
            old = lifecycle.document(fixed, 'role', incomplete=incomplete, segmented=failure_step in ('VerifyWorkspace2','VerifyWorkspace3'))
            documents = {'1': old}; starts.clear()
            execution['StepExecutions'][0]['StepName'] = failure_step
        with tempfile.TemporaryDirectory() as tmp,patch.object(campaign,'STATE',Path(tmp)/'campaign.json'), \
                patch.object(campaign,'base',{'ControllerInstanceId':'cpu'},create=True), \
                patch.object(campaign,'state',{'outputs':{'InstanceId':'gpu','ModelVolumeId':'volume'},'deadline':'2099-01-01T00:00:00'},create=True), \
                patch.object(campaign.infra,'aws',side_effect=lambda n:{'s3':s3,'ssm':ssm,'ec2':ec2}[n]), \
                patch.object(campaign.infra,'stack',return_value={'StackId':'stack'}), \
                patch.object(lifecycle,'cloud_status',return_value={'state':receipt}):
            if incomplete:
                from infra.aws.recovery.finalizer import validate
                for bad in ({'evaluation_result':{}}, {'incomplete':{**receipt['incomplete'],'quiesced':False}},
                            {'verified_archives':[archive]*3}, {'outcome':'completed'}):
                    try: validate({**receipt,**bad},receipt,plan,execution)
                    except ValueError: pass
                    else: raise AssertionError('Unsafe incomplete finalizer admitted')
            recover(receipt,plan);recover(receipt,plan)
            assert len(starts)==1 and starts[0]['DocumentVersion']=='2'
            assert starts[0]['Parameters']=={'Manifest':[manifest]}
            assert len([s for s in documents['2']['mainSteps'] if s['name'].startswith('Verify')])==count
            assert receipt['phase']=='failed' and json.loads(objects[manifest])['phase']=='failed'
            # A terminal repeated timeout gets a distinct immutable journal/version/token.
            receipt['finalizer_execution']='recovery'
            observed['recovery']={**execution,'DocumentVersion':'2','StepExecutions':[
                {'StepName':'VerifyWorkspace','StepStatus':'Failed','FailureMessage':'timed out after 600.0 seconds'}]}
            recover(receipt,plan);recover(receipt,plan)
            assert len(starts)==2 and starts[1]['DocumentVersion']=='3'
            assert starts[0]['ClientToken']!=starts[1]['ClientToken']
            assert len([s for s in documents['3']['mainSteps'] if s['name'].startswith('Verify')])==count+2
            assert len(json.dumps(documents['3']).encode())<65536
            assert json.loads(objects[manifest])['finalizer_execution']=='failed'
            receipt['finalizer_execution']='failed';observed.pop('recovery')
    print(f'Offline finalizer recovery passed: retained hosts, preserved receipt, {count} exact archives, versioned verification and one execution.')


def scored_archive_recovery():
    """Execute the recovery payload with intercepted AWS; never restart a control GPU."""
    from datetime import datetime, timezone
    from infra.aws.recovery import archive as archive_recovery
    payload = b'labelled scored archive recovery control'
    digest = hashlib.sha256(payload).hexdigest()
    key = 'jobs/campaign-backups/workspace/123-' + digest + '.tar.gz'
    archive = {'artifact': 's3://control/' + key, 'sha256': digest}
    plan = {'region': 'control', 'num_designs': 1}
    owner = dict(id='control', controller='cpu', worker='gpu', bucket='control',
        prefix='jobs/control', receipt_key='jobs/control/receipt.json', status_key='jobs/control/status.json',
        stack_id='stack', document='control', document_version='1', guard='guard', role='control-role')
    receipt = dict(phase='failed', finish_mode='retain', controller_stopped=True,
        recovery_disks_retained=True, plan=plan, plan_sha256='frozen', lifecycle=owner,
        finalizer_execution='retain', evaluation_result={'scores': {'status': 'complete',
        'missing_predictions': [], 'missing_submission_slots': 0, 'designs': [{'valid': True}]},
        'jobs': {str(i): {'state': 'succeeded'} for i in range(15)}, 'archive': archive},
        design_result={'archive': archive})
    objects = {key: payload}
    started, commands, finalizers, guards = [], [], [], []
    hosts = {'cpu': 'stopped', 'gpu': 'stopped'}
    class Missing(Exception): pass
    def invocation(**kw):
        if kw['CommandId'] == 'original':
            return dict(Status='TimedOut', ExecutionStartDateTime='2000-01-01T00:00:00Z',
                        ExecutionEndDateTime='2000-01-01T00:01:00Z')
        return dict(Status='Success', StandardOutputContent='saved recovery control')
    s3 = SimpleNamespace(head_object=lambda **kw: dict(ContentLength=len(payload),
        LastModified=datetime(2000, 1, 1, 0, 0, 30, tzinfo=timezone.utc)),
        put_object=lambda **kw: objects.update({kw['Key']: kw['Body']}),
        get_object=lambda **kw: {'Body': io.BytesIO(objects[kw['Key']])})
    ec2 = SimpleNamespace(describe_instances=lambda **kw: {'Reservations': [{'Instances': [
        {'InstanceId': i, 'State': {'Name': hosts[i]}} for i in kw['InstanceIds']]}]},
        start_instances=lambda **kw: (started.extend(kw['InstanceIds']), hosts.update(cpu='running')),
        get_waiter=lambda name: SimpleNamespace(wait=lambda **kw: None))
    ssm = SimpleNamespace(get_automation_execution=lambda **kw: {'AutomationExecution': {'AutomationExecutionStatus': 'Success'}},
        get_command_invocation=invocation, start_automation_execution=lambda **kw:
        (finalizers.append(kw) or {'AutomationExecutionId': 'cleanup'}))
    scheduler = SimpleNamespace(exceptions=SimpleNamespace(ResourceNotFoundException=Missing),
        get_schedule=lambda **kw: (_ for _ in ()).throw(Missing()),
        create_schedule=lambda **kw: guards.append(kw))
    def send(instance, text, timeout):
        commands.append((instance, text, timeout))
        code = text.split("<<'RECOVER'\n", 1)[1].rsplit('\nRECOVER', 1)[0]
        exec(compile(code, '<archive-recovery-control>', 'exec'), {})
        return 'recovery-command'
    with tempfile.TemporaryDirectory() as folder:
        state = {'deadline': '2099-01-01T00:00:00', 'outputs': {'InstanceId': 'gpu'}}
        base = {'ControllerInstanceId': 'cpu', 'Bucket': 'control'}
        with patch.object(campaign, 'STATE', Path(folder) / 'campaign.json', create=True), \
                patch.object(campaign, 'base', base, create=True), patch.object(campaign, 'state', state, create=True), \
                patch.object(campaign, 'initialize', return_value=(base, state)), \
                patch.object(campaign.infra, 'stack', return_value={'StackId': 'stack'}), \
                patch.object(campaign.infra, 'aws', side_effect=lambda n: {'s3': s3, 'ssm': ssm, 'ec2': ec2, 'scheduler': scheduler}[n]), \
                patch.object(lifecycle, 'cloud_status', return_value={'state': receipt}), \
                patch.object(campaign, 'send', side_effect=send), \
                patch('infra.inputs.config.load_plan', return_value=plan), \
                patch.object(runtime_archive, 'archive', return_value={**archive, 'verified': True}):
            archive_recovery.recover(receipt, plan, archive['artifact'], 'original')
            archive_recovery.recover(receipt, plan, archive['artifact'], 'original')
            assert started == ['cpu'] and len(commands) == len(finalizers) == len(guards) == 1
            assert hosts['gpu'] == 'stopped' and '--hosted' not in commands[0][1]
            manifest = json.loads(objects['jobs/control/finish-cleanup.json'])
            assert len(manifest['verified_archives']) == 4 and manifest['plan_sha256'] == 'frozen'
            assert receipt['phase'] == 'failed' and manifest['archive_recovery']['scientific_restart'] is False
            journal_path = Path(folder) / 'archive-recovery-control.json'
            journal = json.loads(journal_path.read_text()); journal.pop('command')
            journal_path.write_text(json.dumps(journal))
            try: archive_recovery.recover(receipt, plan, archive['artifact'], 'original')
            except ValueError as exc: assert 'Uncertain' in str(exc)
            else: raise AssertionError('Uncertain archive recovery command was replayed')
            assert len(commands) == 1
            try: archive_recovery.validate({**receipt, 'evaluation_result': {}}, receipt, plan)
            except ValueError: pass
            else: raise AssertionError('Incomplete scoring accepted for archive recovery')
    print('Offline scored archive recovery passed: existing bytes/readback, CPU-only restart, original guard, frozen four-archive finalizer, idempotent/uncertain request fencing.')


def parallel_finalizers():
    """Build both real IAM/documents, cancel A and run its retained-failure handler."""
    from infra.aws import deploy
    objects, policies, documents, guards, hosts, stopped = {}, {}, {}, {}, {}, []
    resources, states = {}, {}
    class MissingSchedule(Exception):
        pass
    def missing(**kw):
        raise MissingSchedule()
    def describe(InstanceIds):
        return {'Reservations': [{'Instances': [hosts[key] for key in InstanceIds]}]}
    def stop(InstanceIds):
        stopped.extend(InstanceIds)
        for key in InstanceIds:
            hosts[key]['State']['Name'] = 'stopped'
    s3 = SimpleNamespace(
        put_object=lambda **kw: objects.__setitem__((kw['Bucket'], kw['Key']), kw['Body']),
        get_object=lambda **kw: {'Body': io.BytesIO(objects[kw['Bucket'], kw['Key']])})
    iam = SimpleNamespace(create_role=lambda **kw: None,
        put_role_policy=lambda **kw: policies.__setitem__((kw['RoleName'], kw['PolicyName']), json.loads(kw['PolicyDocument'])),
        get_instance_profile=lambda **kw: {'InstanceProfile': {'Roles': [{'RoleName': kw['InstanceProfileName'] + '-role'}]}})
    def create_document(**kw):
        documents[kw['Name']] = json.loads(kw['Content'])
        return {'DocumentDescription': {'DocumentVersion': '1'}}
    ssm = SimpleNamespace(create_document=create_document,
        start_automation_execution=lambda **kw: {'AutomationExecutionId': 'execution-a'},
        get_automation_execution=lambda **kw: {'AutomationExecution': {'StepExecutions': []}})
    scheduler = SimpleNamespace(exceptions=SimpleNamespace(ResourceNotFoundException=MissingSchedule),
        get_schedule=missing, create_schedule=lambda **kw: guards.__setitem__(kw['Name'], kw),
        delete_schedule=lambda **kw: guards.pop(kw['Name']))
    ec2 = SimpleNamespace(describe_instances=describe, stop_instances=stop,
        describe_volumes=lambda **kw: {'Volumes': [{'VolumeId': kw['VolumeIds'][0]}]})
    cfn = SimpleNamespace(list_stack_resources=lambda **kw: {'StackResourceSummaries': resources[kw['StackName']]})
    clients = dict(s3=s3, iam=iam, ssm=ssm, scheduler=scheduler, ec2=ec2, cloudformation=cfn)
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as patches:
        for obj, attr, value in [(deploy, 'BASE', deploy.BASE), (deploy, 'CPU', deploy.CPU),
                (deploy, 'CONFIG_FILE', deploy.CONFIG_FILE), (deploy, 'ROOT', Path(tmp)),
                (campaign, 'base', {}), (campaign, 'state', {}), (campaign, 'STACK', campaign.STACK)]:
            patches.enter_context(patch.object(obj, attr, value, create=True))
        patches.enter_context(patch.object(deploy, 'aws', side_effect=lambda name: clients[name]))
        for index, name in enumerate(('parallel-a', 'parallel-b'), 1):
            plan = {**run.load_plan(), 'deployment': name, 'thread': name}
            deploy.select_deployment(plan)
            campaign.STACK = deploy.stack_name('campaign', plan)
            stack_id = f"arn:aws:cloudformation:{plan['region']}:{plan['account']}:stack/{campaign.STACK}/unique-{index}"
            cpu, worker = 'cpu-' + name, 'gpu-' + name
            hosts.update({key: dict(InstanceId=key, State={'Name': 'running'},
                IamInstanceProfile={'Arn': 'arn:aws:iam::' + plan['account'] + ':instance-profile/' + key})
                for key in (cpu, worker)})
            resources[stack_id] = [dict(LogicalResourceId=key, PhysicalResourceId=value + '-' + name)
                for key, value in dict(SandboxSecurityGroup='sg', DeadlineRole='deadline-role',
                    DeadlineSchedule='deadline-schedule', CapacityBlockLaunchTemplate='lt').items()]
            campaign.base = dict(ControllerInstanceId=cpu, Bucket='artifacts-' + name)
            campaign.state = dict(outputs={'InstanceId': worker, 'ModelVolumeId': 'volume-' + name},
                deadline='2099-01-01T00:00:00')
            state = dict(plan=plan, phase='search', plan_sha256=run.fingerprint(plan))
            with patch.object(deploy, 'stack', return_value={'StackId': stack_id, 'StackStatus': 'CREATE_COMPLETE'}):
                state['lifecycle'] = lifecycle.provision(state)
            lifecycle.publish(state)
            states[name] = state
            owner = state['lifecycle']
            final = policies[owner['role'].rsplit('/', 1)[-1], 'FinishThisCampaign']['Statement']
            host = policies[cpu + '-role', 'Lifecycle-' + owner['id']]['Statement']
            stop_rule = next(s for s in final if s['Action'] == ['ec2:StopInstances'])
            assert {r.rsplit('/', 1)[-1] for r in stop_rule['Resource']} == {cpu, worker}
            send_rule = next(s for s in host if s['Action'] == ['ssm:SendCommand'])
            assert {r.rsplit('/', 1)[-1] for r in send_rule['Resource']} == {'AWS-RunShellScript', cpu, worker}
            describe_rule = next(s for s in host if s['Action'] == ['cloudformation:DescribeStacks'])
            assert describe_rule['Resource'] == [stack_id,
                f"arn:aws:cloudformation:{plan['region']}:{plan['account']}:stack/{deploy.BASE}/*",
                f"arn:aws:cloudformation:{plan['region']}:{plan['account']}:stack/{deploy.CPU}/*"]
            assert next(s for s in host if s['Action'] == ['iam:PassRole'])['Resource'] == owner['role']
            for statement in final:
                if any(action.startswith('s3:') for action in statement['Action']):
                    assert statement['Resource'].startswith('arn:aws:s3:::artifacts-' + name + '/')
            guard = guards[owner['guard']]
            assert json.loads(guard['Target']['Input']) == {'InstanceIds': [cpu]}
            steps = {s['name']: s for s in documents[owner['document']]['mainSteps']}
            assert steps['Delete']['inputs']['StackName'] == stack_id
            assert steps['WaitStopped']['inputs']['InstanceIds'] == [cpu]
        a, b = states['parallel-a'], states['parallel-b']
        assert a['lifecycle']['id'] != b['lifecycle']['id']
        before = {k: v for k, v in objects.items() if k[0] == b['lifecycle']['bucket']}
        # Exercise the real local cancellation CLI, then the independent finish handlers.
        plan = a['plan']
        folder = deployment_dir(plan, Path(tmp)); folder.mkdir(parents=True)
        (folder / 'shakeout.json').write_text(json.dumps(a))
        with patch.object(run, 'ROOT', Path(tmp)), patch.object(run, 'load_plan', return_value=plan), \
                patch.object(run, 'plan', plan, create=True), patch.object(run, 'STATE', None, create=True), \
                patch.object(campaign, 'initialize', return_value=({'Account': plan['account']}, {})), \
                patch.object(sys, 'argv', ['infra/run.py', 'down']):
            run.main()
        assert json.loads(objects[a['lifecycle']['bucket'], a['lifecycle']['prefix'] + '/cancel.json'])['requested']
        lifecycle.request_finish(a, 'retain')
        event = documents[a['lifecycle']['document']]['mainSteps'][1]['inputs']['InputPayload']
        event = {**event, 'manifest': a['lifecycle']['prefix'] + '/finish-retain.json',
                 'execution': a['finalizer_execution'], 'success': False}
        with patch.object(finish.boto3, 'client', side_effect=lambda name: clients[name]):
            finish.stop(event, None)
            finish.record(event, None)
        assert set(stopped) == {'cpu-parallel-a', 'gpu-parallel-a'}
        assert all(hosts[k]['State']['Name'] == 'running' for k in ('cpu-parallel-b', 'gpu-parallel-b'))
        assert b['lifecycle']['guard'] in guards and a['lifecycle']['guard'] not in guards
        assert {k: v for k, v in objects.items() if k[0] == b['lifecycle']['bucket']} == before
    print('Offline parallel finalizers passed: scoped IAM/SSM/stacks/buckets/guards; A cancellation and shutdown leave B running and its objects unchanged.')


def incomplete_archival(hosted=False):
    """Real early stop/finalize/tar/SQLite/readback with intercepted host/AWS transport."""
    from infra.runtime import incomplete, sandbox
    from infra.aws import incomplete as operator
    from infra.inputs import config
    from datetime import datetime, timezone
    import sqlite3
    plan = {**run.load_plan(), 'thread': 'early-control', 'deployment': 'early-a'}
    if hosted:
        cutoff = time.time()-1
        plan.update(archive_only_at=datetime.fromtimestamp(cutoff, timezone.utc).isoformat(),
                    archival_reserve_seconds=3600,
                    gpu_source={'type': 'capacity_block', 'reservation_id': 'cr-00000000000000001'})
    owner = dict(id='early', owner='aws', handoff='active', bucket='early-a', prefix='jobs/early',
                 status_key='jobs/early/status.json', receipt_key='jobs/early/receipt.json',
                 document='early', document_version='1', role='scoped', guard='guard-a',
                 worker='gpu-a', controller='cpu-a', stack_id='stack-a')
    state = dict(plan=plan, plan_sha256='original', lifecycle=owner, phase='search')
    timer = dict(started_at=1000.0, budget_seconds=plan['design_budget_seconds'])
    acquisition = dict(account=plan['account'], region=plan['region'], deployment='early-a',
                       outputs={'InstanceId':'gpu-a','ModelVolumeId':'disk-a'}, gpu_source=plan['gpu_source'])
    settings = dict(plan=plan, owner=owner, plan_sha256='original', thread=plan['thread'],
                    reason='Labelled offline cancellation control', requested_at=2000, deadline=time.time()+20000)
    if hosted: settings['deadline'] = cutoff+3600
    objects = {('early-b', 'jobs/untouched'): b'other deployment evidence'}
    def put(**kw):
        key = kw['Bucket'], kw['Key']
        if kw.get('IfNoneMatch') == '*' and key in objects:
            raise ClientError({'Error': {'Code':'PreconditionFailed'}}, 'PutObject')
        objects[key] = kw['Body']
    s3 = SimpleNamespace(put_object=put,
        get_object=lambda **kw:{'Body':io.BytesIO(objects[kw['Bucket'],kw['Key']])},
        upload_file=lambda path,bucket,key:objects.update({(bucket,key):Path(path).read_bytes()}))
    archive_reads(s3, lambda kw: objects[kw['Bucket'], kw['Key']])
    services, running, logs = [], ['obd-job-job-a'], []
    actual_run = subprocess.run
    def host(command, **kwargs):
        if command[0] == 'systemctl':
            services.append(command)
            missing = (command[1] == 'show' and command[2].startswith('open-binder-design-evaluation@')
                       and command[3] == '--property=LoadState')
            return SimpleNamespace(returncode=0, stdout='not-found\n' if missing else 'inactive\n',
                                   args=command, stderr='')
        if command[0] == 'docker':
            assert command[:2] == ['docker','logs']
            kwargs['stdout'].write(b'untruncated job control log\n'); logs.append(command[-1])
            return SimpleNamespace(returncode=0)
        if command == ['sync']:
            return SimpleNamespace(returncode=0)
        return actual_run(command, **kwargs)
    def docker(*args, **kwargs):
        if args[0] == 'ps':
            out = 'obd-job-job-a\n' if '-a' in args else '\n'.join(running)
        elif args[0] == 'inspect': out = plan['thread']
        elif args[0] == 'stop': running.clear(); out = ''
        else: out = ''
        return SimpleNamespace(returncode=0, stdout=out, stderr='')
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        project, assets = Path(tmp)/'project', Path(tmp)/'models'
        local = project/'.open-binder-design'; local.mkdir(parents=True)
        (local/'aws.json').write_text(json.dumps({'Region':plan['region'],'Bucket':owner['bucket']}))
        folder = deployment_dir(plan, project); folder.mkdir(parents=True)
        (folder/'shakeout.json').write_text(json.dumps(state))
        for sub, data in [('timers/'+plan['thread']+'.json',timer),
                          ('supervisors/'+plan['thread']+'/status.json',{'status':'running','events':[]})]:
            incomplete.write(local/sub, data)
        root = assets/'campaigns'; root.mkdir(parents=True)
        config_path = Path(tmp)/'sandbox.json'; config_path.write_text((local/'aws.json').read_text())
        workspace = root/'workspaces'/plan['thread']; workspace.mkdir(parents=True)
        (workspace/'intermediate.cif').write_bytes(b'partial scientific control output')
        (workspace/'relative-link').symlink_to('intermediate.cif')
        with sqlite3.connect(local/'checkpoints.sqlite') as db:
            db.execute('CREATE TABLE checkpoint(value TEXT)'); db.execute("INSERT INTO checkpoint VALUES('last turn')")
        mapping = {'/opt/open-binder-design/project':project, '/opt/open-binder-design-models/campaigns':root}
        stack.enter_context(patch.object(incomplete,'PROJECT',project))
        stack.enter_context(patch.object(config,'load_plan',return_value=plan))
        stack.enter_context(patch.object(sandbox,'ROOT',root))
        stack.enter_context(patch.object(sandbox,'CONFIG',config_path))
        stack.enter_context(patch.object(sandbox,'docker',side_effect=docker))
        stack.enter_context(patch.object(runtime_archive,'Path',side_effect=lambda value:mapping.get(str(value),Path(value))))
        stack.enter_context(patch.object(subprocess,'run',side_effect=host))
        stack.enter_context(patch('boto3.client',return_value=s3))
        sandbox.initialize_state()
        with sandbox.database() as db:
            db.execute('INSERT INTO campaigns VALUES(?,?,?,?)',(plan['thread'],1000,plan['design_budget_seconds'],1000+plan['design_budget_seconds']))
            db.execute("INSERT INTO jobs(id,thread,state) VALUES('job-a',?,'running')",(plan['thread'],))
            db.execute("INSERT INTO jobs(id,thread,state) VALUES('job-b',?,'queued')",(plan['thread'],))
        original_timer = (local/'timers'/ (plan['thread']+'.json')).read_bytes()
        operator.validate(state,state,acquisition,plan['thread'])
        for changed in ({**state,'plan_sha256':'changed'}, {**state,'lifecycle':{**owner,'worker':'gpu-b'}}):
            try: operator.validate(state,changed,acquisition,plan['thread'])
            except ValueError: pass
            else: raise AssertionError('Another source/deployment was admitted')
        # Evaluation must be rejected before any service or file mutation.
        evaluation = local/'evaluations'/plan['thread']; evaluation.mkdir(parents=True)
        try: incomplete.main(settings,'stop')
        except ValueError: pass
        else: raise AssertionError('Existing evaluation was discarded')
        assert not services; evaluation.rmdir()
        if hosted:
            import base64
            import shlex
            sent, executions = [], []
            def send(**kw):
                sent.append(kw)
                encoded = shlex.split(kw['Parameters']['commands'][0].splitlines()[-1])[-1]
                incomplete.main(json.loads(base64.b64decode(encoded)), 'worker')
                return {'Command': {'CommandId':'hosted-worker-archive'}}
            ssm = SimpleNamespace(send_command=send,
                start_automation_execution=lambda **kw:(executions.append(kw) or {'AutomationExecutionId':'hosted-finish'}))
            with patch.object(run,'plan',plan,create=True), patch.object(run,'STATE',folder/'shakeout.json',create=True), \
                    patch.object(run,'HOSTED',True), patch.object(campaign,'base',{'Bucket':owner['bucket'],'ControllerInstanceId':'cpu-a'},create=True), \
                    patch.object(campaign,'state',{**acquisition,'deadline':datetime.fromtimestamp(settings['deadline'],timezone.utc).isoformat()},create=True), \
                    patch.object(campaign.infra,'aws',side_effect=lambda name:{'s3':s3,'ssm':ssm}[name]), \
                    patch.object(campaign.infra,'SESSION',SimpleNamespace(client=lambda *a,**kw:ssm)), \
                    patch.object(run,'remote_status',return_value='success'):
                with (folder/'shakeout.lock').open('a') as lock:
                    import fcntl
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    with patch.object(run.time,'time',return_value=time.time()-60), \
                            patch.object(run,'controller_json',return_value={'status':'running'}):
                        run.advance(state)
                    assert state['phase']=='search' and not services
                    # First poll is late; use frozen cutoff headroom rather than demanding it again.
                    with patch.object(run.time,'time',return_value=cutoff+90):
                        run.advance(state)
                    assert state['phase']=='archiving-incomplete' and not sent
                    run.advance(state)
                    assert len(sent)==1 and not executions
                    assert 1 <= int(sent[0]['Parameters']['executionTimeout'][0]) <= 2400
                    # A pending command must not resubmit work or finalize early.
                    with patch.object(run,'remote_status',return_value=None): run.advance(state)
                    assert len(sent)==1 and not executions
                    run.advance(state)
                assert len(sent)==1 and len(executions)==1 and state['phase']=='finalizing'
                assert all('open-binder-design-lifecycle.service' not in command for command in services)
                assert executions[0]['Parameters']['Manifest']==[owner['prefix']+'/finish-incomplete.json']
                # A lost SSM response is fenced before another submission.
                uncertain={**state,'phase':'archiving-incomplete'}
                uncertain.pop('incomplete_worker_command')
                try: run.archive_only(uncertain)
                except ValueError as exc: assert 'Uncertain' in str(exc)
                else: raise AssertionError('Uncertain archival was replayed')
            final = state
            settings['stopped'] = {'incomplete': state['incomplete']}
        else:
            for stage in ('stop','worker','controller'):
                incomplete.main(settings,stage)
                result = json.loads(objects[owner['bucket'],owner['prefix']+'/incomplete/'+stage+'.json'])
                if stage=='stop': settings['stopped']=result
                elif stage=='worker': settings['worker']=result
            final = result
        assert final['design_result']['archive']['archive_scope'] == 'submission'
        assert final['evaluation_result']=={'status':'skipped','reason':'operator_cancelled'}
        assert final['outcome']=='cancelled_early' and not running and logs==['obd-job-job-a']
        assert original_timer==(local/'timers'/(plan['thread']+'.json')).read_bytes()
        with sandbox.database() as db:
            assert {r['state'] for r in db.execute('SELECT state FROM jobs')}=={'cancelled'}
        for receipt in [final['design_result']['archive'],final['workspace_archive'],final['controller_archive']]:
            assert receipt['verified']
            payload=objects[owner['bucket'],receipt['artifact'].split('/'+owner['bucket']+'/',1)[1]]
            with tarfile.open(fileobj=io.BytesIO(payload),mode='r:gz') as archive:
                names=archive.getnames()
                if receipt==final['design_result']['archive']:
                    assert not names  # Early control has intermediates but no submitted outputs.
                if receipt==final['workspace_archive']:
                    assert 'control/'+plan['thread']+'/incomplete/obd-job-job-a.log' in names
                    assert 'state.sqlite' in names
                    assert archive.extractfile('workspaces/'+plan['thread']+'/intermediate.cif').read()==b'partial scientific control output'
                if receipt==final['controller_archive']:
                    assert 'checkpoints.sqlite' in names and 'timers/'+plan['thread']+'.json' in names
        # Maintenance helpers must still call older frozen sandbox signatures.
        finalize = sandbox.finalize
        legacy_calls = []
        def legacy_finalize(thread):
            legacy_calls.append(thread)
            return finalize(thread)
        with patch.object(sandbox, 'finalize', legacy_finalize):
            assert incomplete.archive_worker(settings)['design_archive'] == final['design_result']['archive']
        assert legacy_calls == [plan['thread']]
        fixed=operator.fixed_scope(owner,plan,acquisition)
        document=lifecycle.document(fixed,owner['role'],incomplete=True)
        assert len(json.dumps(document).encode())<65536
        steps={s['name']:s for s in document['mainSteps']}
        assert 'VerifyEvaluation' not in steps and steps['Delete']['inputs']['StackName']=='stack-a'
        # Execute the actual compressed Automation script and verify all three real tarballs.
        handlers={}; exec(steps['VerifySubmission']['inputs']['Script'],handlers)
        final.update(finish_mode='incomplete',verified_archives=[final['design_result']['archive'],
                        final['workspace_archive'],final['controller_archive']])
        key=owner['prefix']+'/finish-incomplete.json'; objects[owner['bucket'],key]=json.dumps(final).encode()
        event={**fixed,'manifest':key}
        for i in range(3): assert handlers['verify']({**event,'archive_index':i},None)['mode']=='incomplete'
        segmented=lifecycle.document(fixed,owner['role'],incomplete=True,segmented=True)
        assert len(json.dumps(segmented).encode())<65536
        segment_steps={step['name']:step for step in segmented['mainSteps']}
        assert 'VerifyEvaluation' not in segment_steps
        prior=None
        for segment,name in enumerate(('VerifyWorkspace','VerifyWorkspace2','VerifyWorkspace3')):
            step=segment_steps[name]
            assert step['inputs']['InputPayload']['archive_index']==1
            assert step['inputs']['InputPayload']['archive_segment']==segment
            assert step['nextStep']==('VerifyWorkspace'+str(segment+2) if segment<2 else 'VerifyController')
            if segment:
                previous='VerifyWorkspace'+(str(segment) if segment>1 else '')
                assert step['inputs']['InputPayload']['checkpoint']=='{{ '+previous+'.Checkpoint }}'
            scope={};exec(step['inputs']['Script'],scope)
            result=scope['verify']({**event,'archive_index':1,'archive_segment':segment,
                                  **({'checkpoint':prior} if prior else {})},None)
            assert result['mode']=='incomplete'
            prior=result['checkpoint']
        assert json.loads(prior)['sha256']==final['workspace_archive']['sha256']
        try: handlers['verify']({**event,'archive_index':0,'archive_segment':0},None)
        except ValueError:pass
        else:raise AssertionError('Workspace continuation accepted another archive index')
        archive_key=final['workspace_archive']['artifact'].split('/'+owner['bucket']+'/',1)[1]
        saved=objects[owner['bucket'],archive_key]; objects[owner['bucket'],archive_key]=b'corrupt'
        try: handlers['verify'](event,None)
        except ValueError: pass
        else: raise AssertionError('Corrupt early archive was accepted')
        objects[owner['bucket'],archive_key]=saved
        for evaluation_value in ({'status':'complete'}, {'status':'skipped','reason':'operator_cancelled','archive':{}}):
            final['evaluation_result']=evaluation_value; objects[owner['bucket'],key]=json.dumps(final).encode()
            try: handlers['verify'](event,None)
            except ValueError: pass
            else: raise AssertionError('Early cleanup fabricated or discarded evaluation')
        assert objects['early-b','jobs/untouched']==b'other deployment evidence'
        assert all('early-b' not in str(command) for command in services)
        if hosted:
            print('Offline hosted cutoff passed: unchanged timer, stopped jobs, three real archives, skipped evaluation, replay fence and finalizer readbacks.')
            return
        # Drive the public operation across process boundaries using the real
        # stage receipts above. Pending/uncertain requests cannot submit twice.
        objects.pop((owner['bucket'], key))  # Remove the deliberately invalid control manifest.
        (folder/'shakeout.json').write_text(json.dumps(state))
        acquisition['deadline']='2099-01-01T00:00:00'
        (folder/'campaign.json').write_text(json.dumps(acquisition))
        objects[owner['bucket'],owner['status_key']]=json.dumps(state).encode()
        sent, starts, documents = [], [], {'1':lifecycle.document(fixed,owner['role'])}
        class SSM:
            pending = True
            uncertain = False
            def send_command(self, **kw):
                sent.append(kw)
                if self.uncertain: raise TimeoutError('Interception: lost SendCommand response')
                return {'Command':{'CommandId':'command-'+str(len(sent))}}
            def get_command_invocation(self, **kw):
                if self.pending:
                    self.pending=False
                    return {'Status':'InProgress'}
                return {'Status':'Success'}
            def get_document(self, **kw):
                version = str(len(documents)) if kw['DocumentVersion']=='$LATEST' else kw['DocumentVersion']
                return {'Content':json.dumps(documents[version]),'DocumentVersion':version}
            def update_document(self, **kw):
                documents['2']=json.loads(kw['Content'])
                return {'DocumentDescription':{'DocumentVersion':'2'}}
            def start_automation_execution(self, **kw):
                starts.append(kw); return {'AutomationExecutionId':'early-execution'}
            def get_automation_execution(self, **kw):
                return {'AutomationExecution':{'AutomationExecutionStatus':'InProgress'}}
        ssm=SSM()
        # cloud_status also asks for LastModified; the final receipt is absent.
        def get(**kw):
            if (kw['Bucket'],kw['Key']) not in objects:
                raise ClientError({'Error':{'Code':'NoSuchKey'}},'GetObject')
            return {'Body':io.BytesIO(objects[kw['Bucket'],kw['Key']]),'LastModified':datetime.now(timezone.utc)}
        s3.get_object=get
        session=SimpleNamespace(client=lambda name,**kw:{'s3':s3,'ssm':ssm,
            'sts':SimpleNamespace(get_caller_identity=lambda:{'Account':plan['account']})}[name])
        with patch.object(operator.boto3,'Session',return_value=session), \
                patch.object(operator,'inspect_scope',return_value=fixed), \
                patch.object(campaign.infra,'wait_ssm'), redirect_stdout(io.StringIO()):
            for _ in range(6): operator.execute(folder,plan['thread'],settings['reason'])
            assert len(sent)==3 and len(starts)==1
            assert [x['InstanceIds'] for x in sent]==[['cpu-a'],['gpu-a'],['cpu-a']]
            assert starts[0]['DocumentVersion']=='2'
            journal=json.loads((folder/'incomplete-early.json').read_text())
            assert len(journal['stages'])==3 and journal['execution']=='early-execution'
            assert json.loads((folder/'shakeout.json').read_text())==state
            # A separate isolated run directory models process death between send and saving its ID.
            second=Path(tmp)/'uncertain'; second.mkdir()
            for name in ('shakeout.json','campaign.json'):
                (second/name).write_bytes((folder/name).read_bytes())
            ssm.uncertain=True
            objects[owner['bucket'],owner['status_key']]=json.dumps(state).encode()
            for index in range(2):
                try: operator.execute(second,plan['thread'],settings['reason'])
                except (TimeoutError, ValueError): pass
                else: raise AssertionError('Uncertain submission should halt')
            assert len(sent)==4
        assert all(not any(unit.startswith('open-binder-design-evaluation@') for unit in command[3:])
                   for command in services if command[:3] == ['systemctl','disable','--now'])
    print('Offline early archival passed: real partial files/logs/SQLite/tars, unchanged timer, evaluation rejection, three readbacks, corrupt archive rejection and separate deployment preservation.')


def retirement():
    """Exercise retirement/restarts with tiny S3 controls and intercepted AWS transport."""
    from infra.aws import deploy, retire
    plan = dict(account='123456789012', region='us-east-2', deployment='retirement-control')
    config = dict(Account=plan['account'], Region=plan['region'], Deployment=plan['deployment'],
                  Bucket='retirement-control', ControllerInstanceId='cpu')
    owner = dict(id='control', bucket=config['Bucket'], controller='cpu', worker='gpu',
                 stack_id='old-worker', receipt_key='jobs/control/receipt.json',
                 role='arn:aws:iam::123456789012:role/open-binder-design-finish-control')
    frozen = dict(plan={**plan, 'thread': 'retirement-control'}, plan_sha256='control', lifecycle=owner)
    archives = [dict(artifact=f's3://{config["Bucket"]}/jobs/{name}',
                     sha256=hashlib.sha256(name.encode()).hexdigest())
                for name in ('submission', 'evaluation', 'workspace', 'controller')]
    receipt = dict(**frozen, phase='finished', cleanup_verified=True, controller_stopped=True,
                   finish_mode='cleanup', verified_archives=archives,
                   design_result={'archive': archives[0]}, evaluation_result={'archive': archives[1]},
                   workspace_archive=archives[2], controller_archive=archives[3])
    objects = {f'jobs/{name}': name.encode() for name in ('submission', 'evaluation', 'workspace', 'controller')}
    objects[owner['receipt_key']] = json.dumps(receipt).encode()
    writes, deletes, snapshots = [], [], []
    stacks = {deploy.stack_name(k, plan): dict(StackId=k+'-original', StackName=deploy.stack_name(k, plan),
              StackStatus='CREATE_COMPLETE', Outputs=[dict(OutputKey=key, OutputValue=value)])
              for k, key, value in (('base', 'Bucket', config['Bucket']),
                                    ('controller', 'InstanceId', 'cpu'), ('capacity-network', 'SubnetB', 'subnet'))}
    host = dict(InstanceId='cpu', State={'Name': 'stopped'}, RootDeviceName='/dev/sda1',
                BlockDeviceMappings=[dict(DeviceName='/dev/sda1', Ebs={'VolumeId': 'volume', 'DeleteOnTermination': True})])
    volume = dict(VolumeId='volume', State='in-use', Encrypted=True, Size=16, Attachments=[{'InstanceId': 'cpu'}])
    def describe_stacks(StackName):
        if StackName not in stacks:
            raise ClientError({'Error': {'Code': 'ValidationError', 'Message': 'does not exist'}}, 'DescribeStacks')
        return {'Stacks': [stacks[StackName]]}
    def delete_stack(StackName):
        deletes.append(StackName)
        name = next(k for k, v in stacks.items() if v['StackId'] == StackName)
        del stacks[name]
    def put(**kw):
        assert kw['Bucket'] == config['Bucket'] and kw['IfNoneMatch'] == '*'
        writes.append(kw['Key'])
        if kw['Key'] in objects:
            raise ClientError({'Error': {'Code': 'PreconditionFailed'}}, 'PutObject')
        objects[kw['Key']] = kw['Body']
    s3 = SimpleNamespace(put_object=put)
    def lookup(kw):
        assert kw['Bucket'] == config['Bucket']
        return objects[kw['Key']]
    archive_reads(s3, lookup)
    def paginator(name):
        def pages(**kw):
            if name == 'describe_instances':
                assert kw['Filters'][0]['Values'] == [deploy.stack_name('controller', plan), deploy.stack_name('campaign', plan)]
                hosts = [host] if deploy.stack_name('controller', plan) in stacks else []
                return [{'Reservations': [{'Instances': hosts}]}]
            assert name == 'describe_snapshots' and kw['OwnerIds'] == [plan['account']]
            return [{'Snapshots': snapshots}]
        return SimpleNamespace(paginate=pages)
    def create_snapshot(**kw):
        assert kw['VolumeId'] == 'volume' and not snapshots
        snapshots.append(dict(SnapshotId='snapshot', VolumeId='volume', VolumeSize=16,
                              OwnerId=plan['account'], Encrypted=True, State='pending'))
        raise TimeoutError('Accepted snapshot; response lost')
    def describe_volumes(**kw):
        if deploy.stack_name('controller', plan) not in stacks:
            raise ClientError({'Error': {'Code': 'InvalidVolume.NotFound'}}, 'DescribeVolumes')
        return {'Volumes': [volume]}
    def describe_vpcs(**kw):
        assert kw['VpcIds'] == ['vpc-control']
        if deploy.stack_name('base', plan) not in stacks:
            raise ClientError({'Error': {'Code': 'InvalidVpcID.NotFound'}}, 'DescribeVpcs')
        return {'Vpcs': [{'VpcId': 'vpc-control'}]}
    ec2 = SimpleNamespace(get_paginator=paginator, describe_volumes=describe_volumes, describe_vpcs=describe_vpcs,
                          create_snapshot=create_snapshot, describe_snapshots=lambda **kw: {'Snapshots': snapshots})
    cfn = SimpleNamespace(describe_stacks=describe_stacks, delete_stack=delete_stack,
                          list_stack_resources=lambda **kw: {'StackResourceSummaries': [
                              {'LogicalResourceId': 'VPC', 'PhysicalResourceId': 'vpc-control'},
                              {'LogicalResourceId': 'Artifacts', 'PhysicalResourceId': config['Bucket']}]},
                          get_template=lambda **kw: {'TemplateBody': (deploy.TEMPLATES / 'base.yaml').read_text()})
    clients = dict(ec2=ec2, cloudformation=cfn, s3=s3,
                   sts=SimpleNamespace(get_caller_identity=lambda: {'Account': plan['account']}))
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as patcher:
        folder = Path(tmp)
        (folder / 'aws.json').write_text(json.dumps(config))
        (folder / 'shakeout.json').write_text(json.dumps(frozen))
        original = {p.name: p.read_bytes() for p in folder.iterdir()}
        session = SimpleNamespace(client=lambda service, **kw: clients[service])
        patcher.enter_context(patch.object(retire.boto3, 'Session', return_value=session))
        patcher.enter_context(patch.object(deploy, 'SESSION', session))
        patcher.enter_context(patch.object(deploy, 'REGION', plan['region']))
        assert retire.execute(folder)['mode'] == 'preview'
        assert not writes and not snapshots and not deletes and not (folder / 'retirement.json').exists()
        def rejected():
            try: retire.execute(folder, apply=True)
            except (ValueError, KeyError): pass
            else: raise AssertionError('Unsafe retirement was accepted')
            assert not snapshots and not deletes
        host['State']['Name'] = 'running'; rejected(); host['State']['Name'] = 'stopped'
        worker_name = deploy.stack_name('campaign', plan)
        stacks[worker_name] = {'StackStatus': 'CREATE_COMPLETE'}; rejected(); del stacks[worker_name]
        objects[owner['receipt_key']] = json.dumps({**receipt, 'cleanup_verified': False}).encode(); rejected()
        objects[owner['receipt_key']] = json.dumps(receipt).encode()
        with patch.object(cfn, 'get_template', return_value={'TemplateBody': {'Resources': {
                'Artifacts': {'Type': 'AWS::S3::Bucket', 'DeletionPolicy': 'Delete'}}}}):
            rejected()
        objects['jobs/workspace'] = b'corrupt'; rejected(); objects['jobs/workspace'] = b'workspace'
        try: retire.execute(folder, apply=True)
        except TimeoutError: pass
        else: raise AssertionError('Lost snapshot response was hidden')
        assert len(snapshots) == 1 and not deletes
        assert retire.execute(folder, apply=True)['phase'] == 'snapshot_pending'
        assert len(snapshots) == 1 and not deletes
        snapshots[0]['State'] = 'error'
        try: retire.execute(folder, apply=True)
        except ValueError: pass
        else: raise AssertionError('Failed snapshot allowed deletion')
        snapshots[0]['State'] = 'completed'
        base_name = deploy.stack_name('base', plan)
        stacks[base_name]['StackId'] = 'replacement'
        try: retire.execute(folder, apply=True)
        except ValueError: pass
        else: raise AssertionError('Replacement deployment was accepted')
        stacks[base_name]['StackId'] = 'base-original'
        for component in ('controller', 'capacity-network', 'base'):
            result = retire.execute(folder, apply=True)
            assert result['deleting'] == component and deletes[-1] == component+'-original'
        result = retire.execute(folder, apply=True)
        assert result['phase'] == 'retired' and len(deletes) == 3
        assert json.loads(objects[result['prefix']+'/receipt.json'])['phase'] == 'retired'
        assert retire.execute(folder, apply=True) == result and len(deletes) == 3 and len(snapshots) == 1
        assert original == {name: (folder / name).read_bytes() for name in original}
        with patch.object(deploy, 'deployment_dir', return_value=folder):
            try: deploy.require_available(plan)
            except ValueError: pass
            else: raise AssertionError('Retired deployment records were reused')
        # Exercise the exact AWS script against tiny archived bytes, including lost
        # StartAutomationExecution replies and continuation between separate steps.
        remote = dict(id='remote-control', bucket=config['Bucket'], prefix='jobs/remote-control',
                      terminal_receipt=receipt, verified={})
        inventory = [dict(key=key, head=head, sha256=a['sha256']) for a in archives
                     for key, head in [retire.headers(s3, config['Bucket'], a)]]
        # Portable evaluated campaigns retain seven objects, mostly small refs.
        portable = [dict(obj, head={**obj['head'], 'ContentLength': 20 * 1024**3 if i == 0 else 1024})
                    for i, obj in enumerate((inventory * 2)[:7])]
        bounded = retire.verification_document(remote, portable)
        assert len(retire.encode(bounded)) <= 65536 and len(bounded['mainSteps']) == 8
        assert bounded['outputs'][0] == 'Archive0Part1.Checkpoint'
        documents, starts, execution = [], [], {'AutomationExecutionStatus': 'InProgress'}
        def create_document(**kw):
            documents.append(json.loads(kw['Content']))
            return {'DocumentDescription': {'DocumentVersion': '1'}}
        def start_execution(**kw):
            starts.append(kw['ClientToken'])
            if len(starts) == 1:
                raise TimeoutError('Accepted read-only verification; response lost')
            return {'AutomationExecutionId': 'verification-execution'}
        deleted_documents = []
        clients['ssm'] = SimpleNamespace(create_document=create_document, start_automation_execution=start_execution,
            get_automation_execution=lambda **kw: {'AutomationExecution': execution},
            delete_document=lambda **kw: deleted_documents.append(kw['Name']))
        try: retire.verify_in_aws(remote, inventory, s3, lambda: None)
        except TimeoutError: pass
        else: raise AssertionError('Lost verification reply was hidden')
        assert not retire.verify_in_aws(remote, inventory, s3, lambda: None)
        assert starts[0] == starts[1] and len(documents) == 1 and not remote['verified']
        outputs = {}
        with patch.object(retire.boto3, 'client', return_value=s3):
            for step in documents[0]['mainSteps']:
                assert step['action'] == 'aws:executeScript' and step['onFailure'] == 'Abort'
                namespace = {}; exec(step['inputs']['Script'], namespace)
                event = dict(step['inputs']['InputPayload'])
                if 'checkpoint' in event:
                    event['checkpoint'] = outputs[event['checkpoint'].strip('{} ')][0]
                answer = namespace['checksum'](event, None)
                outputs[step['name'] + '.Checkpoint'] = [answer['checkpoint']]
        execution.update(AutomationExecutionStatus='Success', Outputs=outputs)
        assert retire.verify_in_aws(remote, inventory, s3, lambda: None)
        assert len(remote['verified']) == 4 and len(starts) == 2 and len(deleted_documents) == 1
        assert remote['prefix'] + '/archive-verification.json' in objects
    print('Offline retirement passed: preview, active/retained host barriers, archive corruption, lost snapshot reply, snapshot failure, exact stack IDs, dependency order and restart receipts.')


def main():
    retirement()
    incomplete_archival()
    incomplete_archival(hosted=True)
    parallel_finalizers()
    scored_archive_recovery()
    timed_out_finalizer_recovery()
    timed_out_finalizer_recovery(incomplete=True)
    with tempfile.TemporaryDirectory(prefix="obd-archives-") as directory:
        archives(Path(directory))
    adoption()
    adoption('parallel-a')
    readiness_adoption()
    cancellation()
    # A real hosted evaluation status grows beyond SSM's inline output limit.
    # Exercise the reader and actual phase transition with all 75 job records.
    with tempfile.TemporaryDirectory() as tmp,patch.object(run,'ROOT',Path(tmp)), \
            patch.object(run,'HOSTED',True),patch.object(campaign,'send',side_effect=AssertionError('No hosted self-SSM')), \
            patch.object(run.subprocess,'run',return_value=SimpleNamespace(returncode=1)):
        path=Path(tmp)/'.open-binder-design/evaluation-queues/control/status.json'
        path.parent.mkdir(parents=True)
        large={'status':'running','jobs':{str(i):{'log':'control '*250} for i in range(75)}}
        path.write_text(json.dumps(large))
        assert path.stat().st_size>100000
        assert run.controller_json('evaluation-queues/control/status.json','control')==large
        with patch.object(run,'plan',{'thread':'control'},create=True), \
                patch.object(campaign,'base',{'ControllerInstanceId':'cpu'},create=True), \
                patch.object(campaign,'state',{'outputs':{'InstanceId':'gpu'},'deadline':'2099-01-01T00:00:00'},create=True):
            state={'phase':'evaluation', 'portable_evaluation':True, 'evaluation_service_started':True}
            run.advance(state)
            assert state['phase']=='evaluation'
        path.unlink()
        assert run.controller_json('evaluation-queues/control/status.json','control') is None
        with patch.object(run.subprocess,'run',return_value=SimpleNamespace(returncode=0)):
            try:run.controller_json('evaluation-queues/control/status.json','control')
            except RuntimeError:pass
            else:raise AssertionError('Failed evaluation service was ignored')
    print('Offline hosted evaluation reader passed: oversized 75-job status, phase preservation and service failure.')
    objects={}
    writes=[]
    stopped=[]
    payload=b'archived scientific evidence'
    digest=hashlib.sha256(payload).hexdigest()
    archive={'artifact':'s3://control/jobs/archive','sha256':digest,'finalized_at':200}
    objects['jobs/archive']=payload
    owner={'id':'control','bucket':'control','prefix':'jobs/campaign-lifecycle/control',
           'receipt_key':'jobs/campaign-lifecycle/control/receipt.json','status_key':'jobs/campaign-lifecycle/control/status.json',
           'document':'control','document_version':'1','role':'control','owner':'aws'}
    state={'phase':'search','plan':{'thread':'control','region':'us-west-2','design_budget_seconds':100},
           'lifecycle':owner, 'portable_evaluation':True, 'plan_sha256':'a'*64}
    owner.update(controller='cpu',worker='worker')
    objects[owner['prefix']+'/evaluation-pause.json']=b'{"requested":false}'
    s3=SimpleNamespace(get_object=lambda **kw:{'Body':io.BytesIO(objects[kw['Key']])},
        put_object=lambda **kw:(objects.__setitem__(kw['Key'],kw['Body']),writes.append(kw['Key'])))
    archive_reads(s3, lambda kw: objects[kw['Key']])
    ssm_calls=[]
    ssm=SimpleNamespace(start_automation_execution=lambda **kw:(ssm_calls.append(kw) or {'AutomationExecutionId':'one-execution'}),
        get_automation_execution=lambda **kw:{'AutomationExecution':{'AutomationExecutionStatus':'Success'}})
    def aws(service):
        return {'s3':s3,'ssm':ssm}[service]
    with tempfile.TemporaryDirectory() as tmp, patch.object(campaign,'base',{'Bucket':'control','ControllerInstanceId':'cpu'},create=True), \
            patch.object(campaign,'state',{'outputs':{'InstanceId':'worker'},'deadline':'2099-01-01T00:00:00'},create=True), \
            patch.object(campaign.infra,'aws',side_effect=aws), patch.object(run,'STATE',Path(tmp)/'shakeout.json',create=True), \
            patch.object(run,'HOSTED',True), patch.object(run,'plan',state['plan'],create=True), \
            patch.object(run.time,'time',return_value=200):
        with patch.object(campaign,'send',return_value='controller-role-probe') as probe_send, \
                patch.object(campaign,'await_command'), \
                patch.object(run,'remote_status',return_value=json.dumps({'AutomationExecutionId':'host-execution'})):
            lifecycle.probe(state,run.save)
            lifecycle.probe(state,run.save)
            assert probe_send.call_count==1 and not ssm_calls
            assert 'CheckOnly' in probe_send.call_args.args[1] and 'hostprobe' not in probe_send.call_args.args[1]
            assert state['lifecycle']['host_probe_execution']=='host-execution'
            # Execute the actual remote probe with intercepted AWS transport.
            code=probe_send.call_args.args[1].split("<<'PROBE'\n",1)[1].rsplit('\nPROBE',1)[0]
            for failure, available_after in [(None,0),('AccessDeniedException',240),
                    ('AccessDeniedException',None),('ValidationException',None)]:
                reads=[];starts=[];elapsed=[0]
                def describe(**kwargs):
                    reads.append(kwargs)
                    assert kwargs['Filters']==[{'Key':'InstanceIds','Values':['worker']}]
                    if available_after is None or elapsed[0]<available_after:
                        raise ClientError({'Error':{'Code':failure,'Message':'control'}},'DescribeInstanceInformation')
                    return {'InstanceInformationList':[]}
                client=SimpleNamespace(describe_instance_information=describe,
                    start_automation_execution=lambda **kw:(starts.append(kw) or {'AutomationExecutionId':'live-access-control'}))
                def sleep(seconds):
                    assert seconds==5
                    elapsed[0]+=seconds
                with patch('boto3.client',return_value=client),patch('time.monotonic',side_effect=lambda:elapsed[0]), \
                        patch('time.sleep',side_effect=sleep) as pause,redirect_stdout(io.StringIO()) as output:
                    try:exec(code,{'__name__':'__main__'})
                    except ClientError:
                        assert available_after is None and not starts and not output.getvalue()
                        assert elapsed[0]==(900 if failure=='AccessDeniedException' else 0)
                    else:
                        assert available_after is not None and elapsed[0]==available_after and len(starts)==1
                        assert json.loads(output.getvalue())['AutomationExecutionId']=='live-access-control'
                    assert len(reads)==pause.call_count+1
                    assert probe_send.call_args.args[2]>=elapsed[0]+120
        ssm_calls.clear()
        def status(path,unit=None):
            return {'started_at':100,'budget_seconds':100} if path.startswith('timers/') else {'status':'expired','archive':dict(archive)}
        with patch.object(run,'controller_json',side_effect=status),patch.object(campaign,'send',return_value='start-eval') as send, \
                patch.object(campaign,'await_command'), \
                patch('infra.runtime.evaluation.worker.freeze',return_value=(archive, {'id':'control-request'})), \
                patch('infra.runtime.evaluation.request.claim',return_value={'owner':'control'}):
            run.advance(state)
            assert state['phase']=='evaluation' and send.call_count==1
            # Early terminal search is rejected even when the local clock is later.
            early={**state,'phase':'search'}
            def premature(path,unit=None):
                v=status(path,unit)
                if 'archive' in v:v['archive']['finalized_at']=199
                return v
            with patch.object(run,'controller_json',side_effect=premature):
                try:run.advance(early)
                except ValueError:pass
                else:raise AssertionError('Early completion was admitted')
            assert send.call_count==1
            # Explicit final-hour termination starts evaluation before the original
            # deadline, but only when supervisor and frozen archive receipts agree.
            receipt=dict(thread='control', started_at=100, budget_seconds=100, deadline=200,
                         accepted_at=150, reason='No productive work fits.')
            ended={'status':'completed', 'campaign_end':receipt,
                   'archive':{**archive, 'finalized_at':155, 'campaign_end':receipt}}
            def ended_status(path,unit=None):
                return status(path,unit) if path.startswith('timers/') else ended
            with patch.object(run,'controller_json',side_effect=ended_status), \
                    patch.object(run.time,'time',return_value=160):
                accepted={**state,'phase':'search'}
                run.advance(accepted)
                assert accepted['phase']=='evaluation' and send.call_count==2
                # An archival-only plan cannot enter evaluation after a valid agent stop.
                archival_plan={**state['plan'],'deployment':'early-control',
                    'gpu_source':{'type':'capacity_block','reservation_id':'cr-00000000000000001'},
                    'archive_only_at':'1970-01-01T01:00:00+00:00'}
                with patch.object(run,'plan',archival_plan), patch.object(run,'archive_only') as early_archive:
                    run.advance({**state,'phase':'search'})
                    assert early_archive.call_count==1 and send.call_count==2
            invalid=[]
            for change in ({'thread':'other'}, {'accepted_at':99}, {'accepted_at':200},
                           {'budget_seconds':101}, {'deadline':201}, {'reason':''}):
                changed={**receipt,**change}
                invalid.append({**ended,'campaign_end':changed,
                                'archive':{**ended['archive'],'campaign_end':changed}})
            invalid += [{**ended,'campaign_end':None}, {**ended,'archive':archive},
                        {**ended,'status':'expired'},
                        {**ended,'archive':{**ended['archive'],'finalized_at':149}}]
            for rejected in invalid:
                def invalid_status(path,unit=None):
                    return status(path,unit) if path.startswith('timers/') else rejected
                with patch.object(run,'controller_json',side_effect=invalid_status):
                    try:run.advance({**state,'phase':'search'})
                    except ValueError:pass
                    else:raise AssertionError('Invalid early termination was admitted')
            assert send.call_count==2
        with patch.object(run,'controller_json',return_value={'status':'finished','archive':archive,
                'results':{'control-request':{'status':'pending'}}}):
            run.advance(state)
        assert state['phase']=='cleanup' and state['outcome']=='evaluation_pending'
        # Continue exercising cleanup of historical terminal evidence; its reader
        # remains supported without maintaining the old execution service.
        state.pop('evaluation_archives')
        state.pop('portable_evaluation')
        state['evaluation_result']={'status':'incomplete','archive':archive,'scores':{'missing_units':3}}
        # Exercise cleanup, verified S3 bytes, frozen request and idempotent execution token.
        with patch.object(campaign,'archive_worker',return_value=archive),patch('subprocess.run'), \
                patch('infra.runtime.archive.archive',return_value=archive):
            run.advance(state)
        assert state['phase']=='finalizing' and len(ssm_calls)==1
        lifecycle.request_finish(state,'cleanup')
        assert ssm_calls[0]['ClientToken']==ssm_calls[1]['ClientToken']
        key=ssm_calls[0]['Parameters']['Manifest'][0]
        event={'bucket':'control','manifest':key,'id':'control','thread':'control','worker':'worker',
               'controller':'cpu','volume':'volume','guard':'guard','stack':'stack','execution':'one-execution'}
        with patch.object(finish.boto3,'client',return_value=s3):
            assert finish.verify(event,None)['mode']=='cleanup'
            for index in range(4):
                assert finish.verify({**event, 'archive_index': index},None)['mode']=='cleanup'
            objects['jobs/archive']=b'corruption'
            for index in range(4):
                try:finish.verify({**event, 'archive_index': index},None)
                except ValueError:pass
                else:raise AssertionError('Per-archive checksum corruption was accepted')
            objects['jobs/archive']=payload
            # More than eight ranges exercises the bounded refill and ordered hash.
            large = bytes(range(256)) * (590000) + b'final partial range'
            objects['jobs/large'] = large
            assert finish.archive_digest(s3, 'control', 'jobs/large') == hashlib.sha256(large).hexdigest()
            checkpoint=None
            for segment in range(3):
                checkpoint=finish.archive_digest(s3,'control','jobs/large',segment=segment,
                    checkpoint=checkpoint,segment_bytes=64*1024**2)
                # Round-trip exactly as separate Automation invocations do.
                checkpoint=json.loads(json.dumps(checkpoint))
            assert checkpoint['sha256']==hashlib.sha256(large).hexdigest()
            for changes in ({'key':'jobs/other'},{'offset':1},{'etag':'mutated'}):
                try:finish.archive_digest(s3,'control','jobs/large',segment=2,
                    checkpoint={**checkpoint,**changes},segment_bytes=64*1024**2)
                except ValueError:pass
                else:raise AssertionError('Noncontiguous or mutated checkpoint was accepted')
            original_get = s3.get_object
            def short_range(**kw):
                response = original_get(**kw)
                if 'Range' in kw:
                    response['Body'] = io.BytesIO(b'short')
                return response
            with patch.object(s3, 'get_object', side_effect=short_range):
                try: finish.archive_digest(s3, 'control', 'jobs/large')
                except ValueError: pass
                else: raise AssertionError('Truncated archive range was accepted')
            original_head = s3.head_object
            headers = [original_head(Key='jobs/large'), {'ContentLength': len(large), 'ETag': 'changed'}]
            with patch.object(s3, 'head_object', side_effect=headers):
                try: finish.archive_digest(s3, 'control', 'jobs/large')
                except ValueError: pass
                else: raise AssertionError('Archive mutation during readback was accepted')
            del objects['jobs/large'], large
        class EC2:
            def describe_instances(self,InstanceIds):
                return {'Reservations':[{'Instances':[{'State':{'Name':'stopped' if InstanceIds[0]=='cpu' else 'running'}}]}]}
            def stop_instances(self,InstanceIds):stopped.extend(InstanceIds)
            def describe_volumes(self,**kw):raise ClientError({'Error':{'Code':'InvalidVolume.NotFound'}},'DescribeVolumes')
        ec2=EC2()
        clients={'s3':s3,'ec2':ec2,'cloudformation':SimpleNamespace(describe_stacks=lambda **kw:{'Stacks':[{'StackStatus':'DELETE_COMPLETE'}]}),
                 'scheduler':SimpleNamespace(delete_schedule=lambda **kw:None),
                 'ssm':SimpleNamespace(get_automation_execution=lambda **kw:{'AutomationExecution':{'StepExecutions':[]}})}
        with patch.object(finish.boto3,'client',side_effect=lambda name:clients[name]):
            finish.stop(event,None)
            assert stopped==['worker']
            finish.record({**event,'success':True},None)
            receipt=json.loads(objects[owner['receipt_key']])
            assert receipt['phase']=='finished' and receipt['controller_stopped']
            finish.record({**event,'success':False},None)
            assert json.loads(objects[owner['receipt_key']])['phase']=='failed'
        # Finalization policy is fixed to this stack/hosts; cleanup and failure have distinct paths.
        fixed={**event,'prefix':owner['prefix']}
        doc=lifecycle.document(fixed,'scoped-role')
        steps={s['name']:s for s in doc['mainSteps']}
        names=['VerifySubmission','VerifyEvaluation','VerifyWorkspace','VerifyController']
        for index,name in enumerate(names):
            assert steps[name]['onFailure']=='step:Retain' and steps[name]['timeoutSeconds']==600
            assert steps[name]['inputs']['InputPayload']['archive_index']==index
            assert steps[name]['nextStep']==(names[index+1] if index<3 else 'Choose')
        assert steps['Choose']['inputs']['Choices'][0]['Variable']=='{{ VerifyController.Mode }}'
        assert steps['Delete']['inputs']['StackName']=='stack'
        assert steps['WaitStopped']['inputs']['InstanceIds']==['cpu']
        assert steps['Success']['isEnd'] and steps['Failure']['isEnd']
        assert 'CreateStack' not in json.dumps(doc)
    print('Offline lifecycle integration passed: full-clock gate, incomplete evaluation, verified archives, replay token, corruption rejection, external stop/receipt and retained failure.')


if __name__=='__main__':main()
