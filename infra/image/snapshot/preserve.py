"""Preserve a clean runtime payload and verify a freshly restored volume.

Run prepare, snapshot, verify in order, after all campaigns and builds finish.
Keeps source disks and the new snapshot; deletes verified temporary runtime/restore disks.
"""
from datetime import datetime,timezone
import json
from botocore.exceptions import ClientError
from infra.aws import campaign

STATE=campaign.ROOT/'.open-binder-design/tool-suite-snapshot.json'


def save():
    STATE.write_text(json.dumps(state,indent=2)+'\n')


def remote(script, timeout=7200):
    script = 'cd /opt/open-binder-design/project\nexport PYTHONPATH=/opt/open-binder-design/project\n' + script
    cid=campaign.send(instance,script,timeout)
    state.setdefault('commands',[]).append(cid);save()
    campaign.await_command(instance,cid)
    return campaign.infra.aws('ssm').get_command_invocation(InstanceId=instance,CommandId=cid)


def prepare():
    assert not state.get('snapshot'), 'Use a new preservation record for changed assets'
    key=campaign.bundle()
    remote(f'''aws s3 cp --only-show-errors s3://{campaign.base['Bucket']}/{key} /tmp/preserve-code.tar.gz
tar -xzf /tmp/preserve-code.tar.gz -C /opt/open-binder-design/project
cd /opt/open-binder-design/project
/opt/open-binder-design/service-venv/bin/python - <<'IDLE'
import sqlite3,time,json
from pathlib import Path
from infra.runtime.sandbox import preparation_active
assert not preparation_active(), 'Model preparation is active'
spec=json.loads(Path('infra/image/build/suite.json').read_text())
for name in spec['models']:
 state=json.loads((Path('/opt/open-binder-design-models/suite')/(name+'.json')).read_text())
 assert state.get('prepared') and state.get('weights')=='passed', 'Incomplete preparation: '+name
with sqlite3.connect('/opt/open-binder-design-models/campaigns/state.sqlite') as db:
 assert not db.execute('SELECT thread FROM campaigns WHERE deadline>? AND thread NOT IN (SELECT thread FROM finals)',(time.time(),)).fetchall(), 'Active campaigns'
IDLE
systemctl stop open-binder-design-archive.timer open-binder-design-archive.service open-binder-design-sandbox
bash infra/image/build/export.sh
''')
    if not state.get('runtime_volume'):
        source=ec2.describe_volumes(VolumeIds=[volume])['Volumes'][0]
        token='runtime-'+volume
        result=ec2.create_volume(AvailabilityZone=source['AvailabilityZone'], Size=source['Size'],
            VolumeType='gp3', Iops=6000, Throughput=500, Encrypted=True, ClientToken=token,
            TagSpecifications=[{'ResourceType':'volume','Tags':[{'Key':'Project','Value':'open-binder-design'},
                {'Key':'Name','Value':'open-binder-design-runtime-payload'}]}])
        state['runtime_volume']=result['VolumeId'];save()
    runtime=state['runtime_volume']
    current=ec2.describe_volumes(VolumeIds=[runtime])['Volumes'][0]
    if current['Attachments']:
        assert all(i['InstanceId']==instance and i['Device']=='/dev/sdh' for i in current['Attachments'])
    else:
        ec2.get_waiter('volume_available').wait(VolumeIds=[runtime])
        ec2.attach_volume(VolumeId=runtime,InstanceId=instance,Device='/dev/sdh')
    serial=runtime.replace('-','')
    result=remote(f'''mkdir -p /mnt/open-binder-design-runtime
for attempt in $(seq 1 30); do
 DEVICE=$(lsblk -ndo PATH,SERIAL | awk '$2=="{serial}" {{print $1}}')
 [ -n "$DEVICE" ] && break
 sleep 1
done
test -n "$DEVICE"
if ! blkid "$DEVICE" >/dev/null; then mkfs.ext4 -m 0 "$DEVICE"; fi
if mountpoint -q /mnt/open-binder-design-runtime; then
 test "$(findmnt -n -o SOURCE /mnt/open-binder-design-runtime)" = "$DEVICE"
else
 mount "$DEVICE" /mnt/open-binder-design-runtime
fi
/opt/open-binder-design/service-venv/bin/python -m infra.image.snapshot.runtime_assets \
 --destination /mnt/open-binder-design-runtime --bucket {campaign.base['Bucket']} \
 --history-prefix jobs/tool-suite/build-history/{volume}
sync
''',14400)
    receipt=json.loads(result['StandardOutputContent'].strip().splitlines()[-1])
    state.update(manifest_sha256=receipt['manifest_sha256'], history_archive=receipt['history'])
    save()
    remote(f'''aws s3 cp --only-show-errors /mnt/open-binder-design-runtime/suite-assets.sha256 s3://{campaign.base['Bucket']}/jobs/tool-suite/{runtime}/suite-assets.sha256''')
    state['assets_prepared']=True;save()


def snapshot():
    assert state.get('assets_prepared'),'Run prepare first'
    if not state.get('snapshot'):
        runtime=state['runtime_volume']
        remote('sync\nif mountpoint -q /mnt/open-binder-design-runtime; then umount /mnt/open-binder-design-runtime; fi',300)
        if state.get('snapshot_requested'):
            raise ValueError('Uncertain runtime snapshot creation; inspect AWS before retrying')
        state['snapshot_requested']=True;save()
        result=ec2.create_snapshot(VolumeId=runtime,Description='Open Binder Design lean runtime assets. GPU readiness is acquisition-specific.',
            TagSpecifications=[{'ResourceType':'snapshot','Tags':[{'Key':'Project','Value':'open-binder-design'},
                {'Key':'Name','Value':'open-binder-design-full-toolkit'},{'Key':'RuntimeAssetsVersion','Value':'1'}]}])
        state['snapshot']=result['SnapshotId'];state['created_at']=datetime.now(timezone.utc).isoformat();save()
    publish_manifest()


def publish_manifest():
    # Snapshot identity is already saved; a failed metadata copy is safe to retry.
    # Legacy snapshots already have their own manifest; never replace it from
    # their old shared staging key, which may now belong to a different build.
    if not state.get('runtime_volume'):
        return
    campaign.infra.aws('s3').copy_object(Bucket=campaign.base['Bucket'],
        Key='jobs/tool-suite/'+state['snapshot']+'/suite-assets.sha256',
        CopySource={'Bucket':campaign.base['Bucket'],
                    'Key':'jobs/tool-suite/'+state['runtime_volume']+'/suite-assets.sha256'})


def verify():
    assert state.get('snapshot'),'Run snapshot first'
    publish_manifest()
    ec2.get_waiter('snapshot_completed').wait(SnapshotIds=[state['snapshot']],WaiterConfig={'Delay':15,'MaxAttempts':240})
    state['snapshot_completed']=True;save()
    verified_key = 'cpu_restore_verified'
    if state.get(verified_key):
        publish_verification()
        print('Already verified:',state['snapshot']);return
    if not state.get('restore_volume') or state.get('restore_volume_deleted'):
        zone=ec2.describe_volumes(VolumeIds=[volume])['Volumes'][0]['AvailabilityZone']
        result=ec2.create_volume(SnapshotId=state['snapshot'],AvailabilityZone=zone,VolumeType='gp3',Iops=6000,Throughput=500,TagSpecifications=[{'ResourceType':'volume','Tags':[{'Key':'Project','Value':'open-binder-design'},{'Key':'Name','Value':'open-binder-design-suite-restore-check'}]}])
        state['restore_volume']=result['VolumeId'];state['restore_volume_deleted']=False;save()
    restored=state['restore_volume']
    current=ec2.describe_volumes(VolumeIds=[restored])['Volumes'][0]
    if current['Attachments']:
        assert all(item['InstanceId']==instance and item['Device']=='/dev/sdg' for item in current['Attachments']), 'Restore disk attached elsewhere'
    else:
        ec2.get_waiter('volume_available').wait(VolumeIds=[restored],WaiterConfig={'Delay':5,'MaxAttempts':120})
        ec2.attach_volume(VolumeId=restored,InstanceId=instance,Device='/dev/sdg')
    serial=restored.replace('-','')
    script=f'''mkdir -p /mnt/open-binder-design-suite-verify
for attempt in $(seq 1 30); do
    DEVICE=$(lsblk -ndo PATH,SERIAL | awk '$2=="{serial}" {{print $1}}')
    [ -n "$DEVICE" ] && break
    sleep 1
done
test -n "$DEVICE"
if mountpoint -q /mnt/open-binder-design-suite-verify; then
    test "$(findmnt -n -o SOURCE /mnt/open-binder-design-suite-verify)" = "$DEVICE"
    umount /mnt/open-binder-design-suite-verify
fi
# A snapshot clone shares the source UUID. Give only this disposable clone a
# unique identity so its detachment cannot stop the source mount's systemd units.
tune2fs -O metadata_csum_seed -U random "$DEVICE"
udevadm trigger --subsystem-match=block
udevadm settle
# Large sequential archive reads otherwise repeatedly stall on cold EBS blocks.
blockdev --setra 16384 "$DEVICE"
mount -o ro,noload "$DEVICE" /mnt/open-binder-design-suite-verify
echo '{state['manifest_sha256']}  /mnt/open-binder-design-suite-verify/suite-assets.sha256' | sha256sum -c -
export SNAPSHOT_ROOT=/mnt/open-binder-design-suite-verify SNAPSHOT_MANIFEST=suite-assets.sha256
python3 -m infra.image.snapshot.verify > /tmp/suite-restore-hashes.log
python3 - <<'IMAGES'
import json,subprocess,sys
from pathlib import Path
sys.path.insert(0,'/opt/open-binder-design/project')
from infra.image.snapshot.archives import verify
root=Path('/mnt/open-binder-design-suite-verify');ids=verify(root)
if (root/'runtime-assets.json').exists():
 assert not any((root/name).exists() for name in ('docker','upstream','freebindcraft','build','campaigns','logs','runs','output'))
 assert not (root/'suite/validation').exists()
 from infra.image.snapshot.runtime_assets import FIXTURES
 assert all((root/'runtime-fixtures'/name).is_file() for name in FIXTURES)
 import tempfile
 from infra.checks.fixtures.stage import stage
 with tempfile.TemporaryDirectory() as temporary:
  stage(root,Path(temporary),Path('/opt/open-binder-design/project'))
# Re-register every added image from restored exports, then exercise offline CPU access.
for filename,image in ids.items():
 name=filename.removeprefix('suite-').removesuffix('.tar')
 subprocess.run(['docker','image','rm','-f',image],check=True)
 subprocess.run(['docker','load','-i',str(root/'images'/filename)],check=True)
 assert subprocess.check_output(['docker','image','inspect','--format','{{{{.Id}}}}',image],text=True).strip()==image
 if filename.startswith('suite-') and name!='analysis':subprocess.run(['docker','tag',image,'open-binder-design-'+name+':pinned'],check=True)
subprocess.run(['python3','-m','infra.runtime.register'],check=True)
assert subprocess.check_output(['docker','image','inspect','--format','{{{{.Id}}}}','open-binder-design-analysis:pinned'],text=True).strip()==ids['suite-analysis.tar']
result=subprocess.run(['docker','run','--rm','--network','none','--runtime','runc','-e','NVIDIA_VISIBLE_DEVICES=void','-v',str(root/'literature')+':/literature:ro','-v','/opt/open-binder-design/project/evaluation:/opt/evaluation:ro','-e','PYTHONPATH=/opt',ids['suite-analysis.tar'],'python','-c','from pathlib import Path; import gemmi,numpy,Bio; from evaluation.prediction_io import normalize; assert Path("/literature/INDEX.md").is_file(); print("Restored analysis image and literature accessible offline")'],capture_output=True,text=True,check=True)
print(result.stdout)
print(json.dumps({{'image_ids':ids,'{verified_key}':True}}))
IMAGES
aws s3 cp --only-show-errors /tmp/suite-restore-hashes.log s3://{campaign.base['Bucket']}/jobs/tool-suite/{state['snapshot']}/hash-verification.log
umount /mnt/open-binder-design-suite-verify
'''
    try:
        remote(script,7200)
    finally:
        remote('mountpoint -q /mnt/open-binder-design-suite-verify && umount /mnt/open-binder-design-suite-verify || true',300)
        ec2.detach_volume(VolumeId=restored,InstanceId=instance)
        ec2.get_waiter('volume_available').wait(VolumeIds=[restored],WaiterConfig={'Delay':5,'MaxAttempts':120})
        ec2.delete_volume(VolumeId=restored);state['restore_volume_deleted']=True;save()
    remote('mountpoint -q /opt/open-binder-design-models\nsystemctl is-active --quiet docker\ntimeout 15 docker info --format "{{.ID}}" >/dev/null',60)
    state[verified_key]=True;state['verified_at']=datetime.now(timezone.utc).isoformat();save()
    publish_verification()
    print('Verified snapshot:',state['snapshot'],flush=True)


def publish_verification():
    ec2.create_tags(Resources=[state['snapshot']],Tags=[{'Key':'CPURestoreVerified','Value':'true'}])
    campaign.infra.aws('s3').put_object(Bucket=campaign.base['Bucket'],Key='jobs/tool-suite/'+state['snapshot']+'/verification.json',Body=json.dumps(state,indent=2).encode())
    cleanup_runtime()


def cleanup_runtime():
    if not state.get('runtime_volume') or state.get('runtime_volume_deleted'):
        return
    assert state.get('cpu_restore_verified'), 'Keep runtime disk until fresh restore verification'
    runtime=state['runtime_volume']
    try:
        current=ec2.describe_volumes(VolumeIds=[runtime])['Volumes'][0]
        if current['Attachments']:
            assert all(item['InstanceId']==instance for item in current['Attachments'])
            ec2.detach_volume(VolumeId=runtime,InstanceId=instance)
        ec2.get_waiter('volume_available').wait(VolumeIds=[runtime])
        ec2.delete_volume(VolumeId=runtime)
    except ClientError as exc:
        if exc.response['Error']['Code']!='InvalidVolume.NotFound':
            raise
    state['runtime_volume_deleted']=True;save()


def initialize():
    global STATE, instance, volume, ec2, state
    instance = campaign.state['outputs']['InstanceId']
    volume = campaign.state['outputs']['ModelVolumeId']
    ec2 = campaign.infra.aws('ec2')
    STATE = campaign.STATE.parent / 'images' / (volume + '.json')
    STATE.parent.mkdir(parents=True, exist_ok=True)
    state = json.loads(STATE.read_text()) if STATE.exists() else dict(instance=instance, source_volume=volume)
    if state['instance'] != instance or state['source_volume'] != volume:
        raise ValueError('Snapshot preservation record belongs to another builder')
