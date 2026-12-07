"""Prepare Open Binder Design: base, inputs, image, status, down, retire.

Image preparation uses a bounded CPU builder, verifies a fresh snapshot restore,
and cleans up. GPU validation belongs to run.py after capacity acquisition.
"""
import argparse
import fcntl
import json
import os
from pathlib import Path
import shlex
import sys

if __package__ in (None, ''):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import boto3
from dotenv import load_dotenv
from infra.aws import campaign, deploy
from infra.aws.bundle import fingerprint
from infra.inputs.config import ROOT, load_plan, deployment_dir, deployment_id


def inputs(plan):
    from infra.inputs.target import verify as target
    from infra.inputs.literature import verify as literature
    target(ROOT / 'targets' / plan['target'], plan['target'])
    literature(ROOT / 'campaign-literature')
    print('Reviewed target and literature inputs verified')


def base(plan):
    deploy.select_deployment(plan)
    deploy.REGION = plan['region']
    deploy.SESSION = boto3.Session(region_name=plan['region'])
    if deploy.aws('sts').get_caller_identity()['Account'] != plan['account']:
        raise ValueError('Wrong AWS account')
    load_dotenv(ROOT / '.env', override=True)
    if not os.environ.get('LANGSMITH_API_KEY'):
        raise ValueError('LANGSMITH_API_KEY is required for the controller')
    os.environ.update(BEDROCK_MODEL_ID=plan['model'],
                      BEDROCK_REGION=plan['bedrock_region'])
    config = deploy.deploy(plan['availability_zones'][0], deployment_id(plan))
    try:
        ec2 = deploy.aws('ec2')
        subnet = ec2.describe_subnets(SubnetIds=[config['SubnetId']])['Subnets'][0]
        table = ec2.describe_route_tables(Filters=[{'Name': 'association.subnet-id',
            'Values': [subnet['SubnetId']]}])['RouteTables'][0]
        zones = plan['availability_zones'][1:]
        extra = deploy.apply(deploy.stack_name('capacity-network', plan), 'capacity_network.yaml',
            {'VpcId': subnet['VpcId'], 'RouteTableId': table['RouteTableId'],
             **{'Zone' + key: zones[i] if i < len(zones) else '' for i, key in enumerate('BCD')}})
        folder = deployment_dir(plan, ROOT)
        folder.mkdir(parents=True, exist_ok=True)
        (folder / 'subnets.json').write_text(json.dumps([config['SubnetId'],
            *[extra[k] for k in sorted(extra)]], indent=2) + '\n')
        cpu = config['ControllerInstanceId']
        status = ec2.describe_instances(InstanceIds=[cpu])['Reservations'][0]['Instances'][0]['State']['Name']
        if status == 'stopping':
            ec2.get_waiter('instance_stopped').wait(InstanceIds=[cpu])
            status = 'stopped'
        if status == 'stopped':
            ec2.start_instances(InstanceIds=[cpu])
        deploy.wait_ssm(cpu)
        deploy.command(config['ControllerInstanceId'],
            'timeout 900 sh -c "until test -f /opt/open-binder-design/controller.ready; do sleep 5; done"', 950)
    finally:
        deploy.aws('ec2').stop_instances(InstanceIds=[config['ControllerInstanceId']])
        deploy.aws('ec2').get_waiter('instance_stopped').wait(InstanceIds=[config['ControllerInstanceId']])
    print('Shared infrastructure prepared; controller stopped; no GPU acquired')


def image(plan, snapshot, lifetime):
    from infra.image.snapshot import preserve
    inputs(plan)
    campaign.base, campaign.state = campaign.initialize(plan['region'], plan=plan)
    if campaign.base['Account'] != plan['account']:
        raise ValueError('Wrong AWS account')
    current = campaign.infra.stack(campaign.STACK)
    if current and not campaign.state.get('cpu_only'):
        raise ValueError('An experiment deployment exists; do not replace it with a builder')
    if not current:
        campaign.up('m7i.4xlarge', snapshot, lifetime_hours=lifetime, cpu_only=True)
    instance = campaign.state['outputs']['InstanceId']
    prepared = campaign.state.setdefault('preparation', {})
    digest = fingerprint(plan)
    if prepared.get('source_sha256', digest) != digest:
        raise ValueError('Builder source changed; preserve the failed build before starting a new one')
    prepared['source_sha256'] = digest
    campaign.save(campaign.state)
    pins = json.loads((ROOT / 'infra/image/build/pins.json').read_text())
    key = campaign.bundle()
    prefix = f'''mkdir -p /opt/open-binder-design/project
aws s3 cp --only-show-errors s3://{campaign.base['Bucket']}/{key} /tmp/preparation.tar.gz
tar -xzf /tmp/preparation.tar.gz -C /opt/open-binder-design/project
cd /opt/open-binder-design/project
export PYTHONPATH=/opt/open-binder-design/project
bash infra/image/build/package_guard.sh
'''
    steps = {
        'baseline': 'export UPSTREAM_COMMIT=' + shlex.quote(pins['upstream']['commit']) +
            '\nbash infra/image/build/baseline.sh\nmkdir -p /opt/open-binder-design-models/build\n'
            'cp infra/image/build/pins.json /opt/open-binder-design-models/build/pins.json\n'
            'python3 -m infra.image.snapshot.manifest',
        'suite': 'python3 -m infra.image.build.suite',
        'analysis': 'DOCKERFILE=$(python3 -m infra.image.build.protect_build "$PWD" "$PWD/infra/image/build/analysis.Dockerfile")\n'
            'docker build --progress plain -f "$DOCKERFILE" -t open-binder-design-analysis:pinned .',
    }
    try:
        for name, command in steps.items():
            if name not in prepared:
                prepared[name] = campaign.send(instance, prefix + command, 21600)
                campaign.save(campaign.state)
            campaign.await_command(instance, prepared[name])
        if not prepared.get('runtime_installed'):
            campaign.install()
            prepared['runtime_installed'] = True
            campaign.save(campaign.state)
        preserve.initialize()
        if not preserve.state.get('assets_prepared'):
            preserve.prepare()
        preserve.snapshot()
        preserve.verify()
        (campaign.STATE.parent / 'prepared-image.json').write_text(json.dumps(preserve.state, indent=2) + '\n')
        print('CPU-prepared, restore-verified snapshot:', preserve.state['snapshot'])
        campaign.down()
    except BaseException:
        stop_builder()
        raise


def stop_builder():
    if not getattr(campaign, 'state', {}).get('cpu_only'):
        return
    ec2 = campaign.infra.aws('ec2')
    owned = ec2.describe_instances(Filters=[{'Name': 'tag:aws:cloudformation:stack-name',
        'Values': [campaign.STACK]}, {'Name': 'instance-state-name', 'Values': ['pending', 'running']}])
    ids = [i['InstanceId'] for r in owned['Reservations'] for i in r['Instances']]
    cpu = campaign.base['ControllerInstanceId']
    status = ec2.describe_instances(InstanceIds=[cpu])['Reservations'][0]['Instances'][0]['State']['Name']
    if status in ('pending', 'running'):
        ids.append(cpu)
    if ids:
        ec2.stop_instances(InstanceIds=ids)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('operation', choices=['base', 'inputs', 'image', 'status', 'down', 'retire',
        'retention-setup', 'retention', 'retention-cleanup', 'retention-enable', 'archive-get', 'archive-pin'])
    parser.add_argument('--snapshot', help='Optional starting snapshot; omitted builds from a blank disk')
    parser.add_argument('--lifetime-hours', type=float, default=18, help='Independent CPU builder stop guard')
    parser.add_argument('--run-dir', type=Path, help='Original deployment record directory for retirement')
    parser.add_argument('--execute', action='store_true', help='Apply retirement; otherwise retire only previews')
    parser.add_argument('--region', choices=['us-east-2', 'us-west-2'], help='Regional archival operation')
    parser.add_argument('--bucket', help='Original deployment bucket to archive')
    parser.add_argument('--limit', type=int, help='Maximum source versions for a bounded archival pass')
    parser.add_argument('--artifact', help='Original S3 artifact URI, or snapshot ID for archive-pin')
    parser.add_argument('--output', type=Path, help='New archive file or history directory to restore')
    parser.add_argument('--reason', help='Reason for an explicit retention pin')
    args = parser.parse_args()
    if args.operation.startswith('retention') or args.operation.startswith('archive-'):
        if not args.region:
            parser.error('archival operations require --region')
        session = boto3.Session(region_name=args.region)
        from infra.aws.retention.archive import archive_bucket, migrate
        from infra.runtime.retention import encoded
        from infra.aws.retention.lock import regional_lock
        from contextlib import nullcontext
        if args.operation == 'retention-setup':
            from infra.aws.retention.setup import setup
            result = setup(args.region, apply=args.execute)
        elif args.operation == 'retention-cleanup':
            from infra.aws.retention.cleanup import cleanup
            with regional_lock(session) if args.execute else nullcontext():
                result = cleanup(session, apply=args.execute)
        elif args.operation == 'retention':
            if not args.bucket:
                parser.error('retention requires --bucket')
            if args.limit is not None and args.limit < 1:
                parser.error('--limit must be positive')
            with regional_lock(session) if args.execute else nullcontext():
                result = migrate(session, args.bucket, ROOT / '.open-binder-design/retention-cache' / args.bucket,
                                 apply=args.execute, limit=args.limit)
                if args.execute and not args.limit and result.get('source'):
                    from infra.aws.retention.compaction import compact_deployment, collect_unreferenced
                    result['compaction'] = compact_deployment(session, args.bucket,
                        ROOT / '.open-binder-design/retention-cache' / args.bucket)
                    result['collection'] = collect_unreferenced(session, ROOT / '.open-binder-design/retention-cache', apply=True)
        elif args.operation == 'archive-get':
            if not args.artifact or not args.output:
                parser.error('archive-get requires --artifact and --output')
            from infra.runtime.retained import retrieve
            with regional_lock(session):
                result = retrieve(session, args.artifact, args.output)
        elif args.operation == 'archive-pin':
            if not args.artifact or not args.reason:
                parser.error('archive-pin requires --artifact and --reason')
            bucket = archive_bucket(session.client('sts').get_caller_identity()['Account'], args.region)
            from infra.aws.retention.setup import pin
            with regional_lock(session) if args.execute else nullcontext():
                result = pin(session, args.artifact, args.reason, apply=args.execute)
        else:
            result = {'enabled': True, 'review_hours': 48, 'controller_snapshot_days': 60}
            if args.execute:
                bucket = archive_bucket(session.client('sts').get_caller_identity()['Account'], args.region)
                session.client('s3').put_object(Bucket=bucket, Key='policy/enabled.json', Body=encoded(result))
        print(json.dumps(result, indent=2, default=str))
        return
    if args.operation == 'retire':
        if not args.run_dir:
            parser.error('retire requires --run-dir pointing to the original deployment records')
        from infra.aws.retire import execute
        result = execute(args.run_dir, apply=args.execute)
        print(json.dumps({k: v for k, v in result.items() if k not in
                         ('terminal_receipt', 'verified')}, indent=2))
        return
    if args.run_dir or args.execute:
        parser.error('--run-dir and --execute belong to retire')
    plan = load_plan()
    if args.operation == 'inputs':
        inputs(plan)
        return
    folder = deployment_dir(plan, ROOT)
    folder.mkdir(parents=True, exist_ok=True)
    # Share acquisition's lock: setup cannot race an experiment or another builder.
    with (folder / 'shakeout.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if args.operation == 'status':
            for name in ('campaign.json', 'prepared-image.json', 'tool-suite-snapshot.json', 'retirement.json'):
                path = folder / name
                if path.exists():
                    print(name, path.read_text())
        elif args.operation == 'base':
            deploy.require_available(plan)
            frozen = folder / 'shakeout.json'
            if frozen.exists():
                raise ValueError('Preserve the frozen run and verify its cleanup before base preparation')
            base(plan)
        elif args.operation == 'image':
            try:
                image(plan, args.snapshot, args.lifetime_hours)
            except BaseException:
                stop_builder()
                raise
        else:
            campaign.base, campaign.state = campaign.initialize(plan['region'], plan=plan)
            if campaign.base['Account'] != plan['account'] or not campaign.state.get('cpu_only'):
                raise ValueError('This command cleans up only this account’s CPU preparation deployment')
            if campaign.infra.stack(campaign.STACK):
                from infra.image.snapshot import preserve
                preserve.initialize()
                if not preserve.state.get('cpu_restore_verified'):
                    stop_builder()
                    raise ValueError('Builder stopped; retain its disk until a snapshot passes restoration verification')
            campaign.down()


if __name__ == '__main__':
    main()
