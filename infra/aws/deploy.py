"""AWS helpers for this experiment; the public entry points are prepare.py/run.py."""
import json
import os
from pathlib import Path
import time
from botocore.config import Config
from botocore.exceptions import ClientError
from infra.aws.bundle import source_archive
from agent.models import model_resources, settings, REGIONS
from infra.inputs.config import deployment_dir, deployment_id

ROOT = Path(__file__).resolve().parents[2]
TEMPLATES = ROOT / 'infra/aws/templates'
CONFIG_FILE = ROOT / '.open-binder-design/aws.json'
BASE, CPU = 'open-binder-design-base', 'open-binder-design-controller'
REGION = None
SESSION = None


def select_deployment(plan):
    """Select every mutable AWS namespace together, before any cloud operation."""
    global BASE, CPU, CONFIG_FILE
    BASE, CPU = stack_name('base', plan), stack_name('controller', plan)
    CONFIG_FILE = (deployment_dir(plan, ROOT) / 'aws.json' if deployment_id(plan)
                   else ROOT / '.open-binder-design/aws.json')


def stack_name(component, plan):
    name = deployment_id(plan)
    return 'open-binder-design-' + component + ('-' + name if name else '')


def require_available(plan):
    if (deployment_dir(plan, ROOT) / 'retirement.json').exists():
        raise ValueError('Deployment retirement has started; resume retirement, do not reuse its records')


def aws(service):
    return SESSION.client(service, config=Config(connect_timeout=10, read_timeout=30,
                         retries={"max_attempts": 3, "mode": "standard"}))


def stack(name):
    try:
        return aws("cloudformation").describe_stacks(StackName=name)["Stacks"][0]
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ValidationError" and "does not exist" in str(exc):
            return None
        raise


def wait_stack(name, delete=False, timeout=900):
    deadline, previous = time.monotonic() + timeout, None
    while time.monotonic() < deadline:
        current = stack(name)
        if not current and delete:
            return {}
        if not current:
            raise RuntimeError(f"Missing stack {name}")
        state = current["StackStatus"]
        if state != previous:
            print(f"{name}: {state}", flush=True)
            previous = state
        if not delete and state in ("CREATE_COMPLETE", "UPDATE_COMPLETE"):
            return {v["OutputKey"]: v["OutputValue"] for v in current.get("Outputs", [])}
        if not state.endswith("IN_PROGRESS"):
            events = aws("cloudformation").describe_stack_events(StackName=name)["StackEvents"]
            reasons = [f"{e['LogicalResourceId']}: {e.get('ResourceStatusReason', '')}"
                       for e in events if e["ResourceStatus"].endswith("FAILED")]
            if any("DescribeEvents" in reason for reason in reasons):
                details = aws("cloudformation").describe_events(StackName=current["StackId"])["OperationEvents"]
                reasons += [f"{e.get('LogicalResourceId')}: {e['ValidationStatusReason']}"
                            for e in details if e.get("ValidationStatusReason")]
            raise RuntimeError(f"{name} {state}: " + "; ".join(reasons[:5]))
        time.sleep(5)
    raise TimeoutError(f"Timed out waiting for {name}")


def apply(name, filename, parameters):
    cfn = aws("cloudformation")
    template = (TEMPLATES / filename).read_text()
    cfn.validate_template(TemplateBody=template)
    args = dict(StackName=name, TemplateBody=template, Capabilities=["CAPABILITY_IAM"],
                Parameters=[{"ParameterKey": k, "ParameterValue": str(v)} for k, v in parameters.items()],
                Tags=[{"Key": "Project", "Value": "open-binder-design"}])
    existing = stack(name)
    if existing and existing["StackStatus"] == "ROLLBACK_COMPLETE":
        cfn.delete_stack(StackName=name)
        wait_stack(name, delete=True)
        existing = None
    if existing:
        try:
            cfn.update_stack(**args)
        except ClientError as exc:
            if "No updates are to be performed" not in str(exc):
                raise
    else:
        cfn.create_stack(**args, TimeoutInMinutes=15)
    return wait_stack(name)


def render(filename, config, revision):
    text = (ROOT / 'infra/runtime' / filename).read_text()
    for marker, value in {"BUCKET": config["Bucket"], "REGION": REGION, "REVISION": revision,
                          "CONFIG": json.dumps(config)}.items():
        text = text.replace("@" + marker + "@", value)
    text = text.replace('@PACKAGE_GUARD@', (ROOT / 'infra/image/build/package_guard.sh').read_text())
    if len(text) > 4096:
        raise ValueError("Bootstrap exceeds CloudFormation parameter size")
    return text


def package(config):
    import hashlib
    data = source_archive()
    revision = hashlib.sha256(data).hexdigest()
    aws('s3').put_object(Bucket=config['Bucket'], Key=f'bootstrap/{revision}/project.tar.gz', Body=data)
    return revision


def update_secrets(config):
    tracing = {k: os.environ[k] for k in ("LANGSMITH_API_KEY", "LANGSMITH_ENDPOINT", "LANGSMITH_WORKSPACE_ID",
                                         "LANGSMITH_PROJECT") if os.environ.get(k)}
    if config.get('Deployment'):
        tracing['LANGSMITH_PROJECT'] = (tracing.get('LANGSMITH_PROJECT') or 'open-binder-design') + '-' + config['Deployment']
    model_id, region = settings()
    controller = {**tracing, "BEDROCK_MODEL_ID": model_id, "BEDROCK_REGION": region}
    for arn, values in ((config["SecretArn"], tracing), (config["ControllerSecretArn"], controller)):
        aws("secretsmanager").put_secret_value(SecretId=arn, SecretString=json.dumps(values))


def update_controller_models(config):
    """Upgrade only the retained controller policy, without replacing legacy resources."""
    iam = aws('iam')
    arn = config['ControllerPolicyArn']
    policy = iam.get_policy(PolicyArn=arn)['Policy']
    document = iam.get_policy_version(PolicyArn=arn, VersionId=policy['DefaultVersionId'])['PolicyVersion']['Document']
    statements = [s for s in document['Statement'] if s.get('Effect') == 'Allow'
                  and set(s.get('Action', [])) == {'bedrock:InvokeModel',
                      'bedrock:InvokeModelWithResponseStream', 'bedrock:GetInferenceProfile'}]
    if len(statements) != 1:
        raise ValueError('Expected one dedicated controller Bedrock policy statement')
    statement = statements[0]
    # Include each reviewed source region, even when the CPU lives elsewhere.
    resources = sorted(set(resource for region in REGIONS
                           for resource in model_resources(config['Account'], region)))
    if sorted(statement['Resource']) == resources:
        return
    statement['Resource'] = resources
    versions = iam.list_policy_versions(PolicyArn=arn)['Versions']
    if len(versions) >= 5:
        oldest = min((v for v in versions if not v['IsDefaultVersion']), key=lambda v: v['CreateDate'])
        iam.delete_policy_version(PolicyArn=arn, VersionId=oldest['VersionId'])
    iam.create_policy_version(PolicyArn=arn, PolicyDocument=json.dumps(document), SetAsDefault=True)


def image(version):
    storage = "ebs-gp3" if version == "24.04" else "ebs-gp2"
    name = f"/aws/service/canonical/ubuntu/server/{version}/stable/current/amd64/hvm/{storage}/ami-id"
    return aws("ssm").get_parameter(Name=name)["Parameter"]["Value"]


def deploy(zone=None, deployment=''):
    # Preparation must not overwrite secrets or stop a controller used by another
    # checkout. A retained worker also means this deployment is still occupied.
    suffix = '-' + deployment if deployment else ''
    if stack('open-binder-design-campaign' + suffix):
        raise ValueError('Deployment has a retained worker; finish or recover it before base preparation')
    retained = stack(CPU)
    if retained:
        cpu = next(v['OutputValue'] for v in retained['Outputs'] if v['OutputKey'] == 'InstanceId')
        status = aws('ec2').describe_instances(InstanceIds=[cpu])['Reservations'][0]['Instances'][0]['State']['Name']
        if status != 'stopped':
            raise ValueError('Retained controller must be stopped before base preparation')
    existing = stack(BASE)
    zone = zone or (next(p["ParameterValue"] for p in existing["Parameters"] if p["ParameterKey"] == "AvailabilityZone")
                    if existing else REGION + "a")
    account = aws('sts').get_caller_identity()['Account']
    if existing and existing['StackStatus'] != 'ROLLBACK_COMPLETE':
        deployed_zone = next(p['ParameterValue'] for p in existing['Parameters'] if p['ParameterKey'] == 'AvailabilityZone')
        if zone != deployed_zone:
            raise ValueError('Existing primary subnet is in another AZ; retain it and select additional capacity AZs')
        outputs = {v['OutputKey']: v['OutputValue'] for v in existing['Outputs']}
    else:
        outputs = apply(BASE, 'base.yaml', {'AvailabilityZone': zone})
    config = {**outputs, 'Region': REGION, 'Account': account}
    if deployment:
        config['Deployment'] = deployment
    update_controller_models(config)
    CONFIG_FILE.parent.mkdir(parents=True, exist_ok=True)
    CONFIG_FILE.write_text(json.dumps(config, indent=2) + "\n")
    update_secrets(config)
    revision = package(config)
    if retained:
        # Re-preparation must retain the controller disk and its run history.
        # Campaign installation updates source; a newer base AMI is not a migration.
        controller = {v['OutputKey']: v['OutputValue'] for v in retained['Outputs']}
    else:
        controller = apply(CPU, "controller.yaml", {"ImageId": image("24.04"), "SubnetId": config["SubnetId"],
                           "SecurityGroupId": config["SecurityGroupId"], "ControllerProfile": config["ControllerProfile"],
                           "Bootstrap": render("controller_bootstrap.sh", config, revision)})
    config.update(ControllerInstanceId=controller["InstanceId"], Revision=revision)
    CONFIG_FILE.write_text(json.dumps(config, indent=2) + "\n")
    print('Infrastructure deployed; configuration saved to', CONFIG_FILE, flush=True)
    return config


def command(instance, script, timeout=300):
    ssm = aws("ssm")
    deadline = time.monotonic() + 120
    while True:
        try:
            command_id = ssm.send_command(InstanceIds=[instance], DocumentName="AWS-RunShellScript",
                                        Parameters={"commands": [script], "executionTimeout": [str(timeout)]},
                                        TimeoutSeconds=timeout)["Command"]["CommandId"]
            break
        except ssm.exceptions.InvalidInstanceId:
            if time.monotonic() >= deadline:
                raise
            time.sleep(5)
    deadline = time.monotonic() + timeout + 30
    while time.monotonic() < deadline:
        try:
            invocation = ssm.get_command_invocation(CommandId=command_id, InstanceId=instance)
        except ssm.exceptions.InvocationDoesNotExist:
            time.sleep(3)
            continue
        if invocation["Status"] not in ("Pending", "InProgress", "Delayed"):
            if invocation["Status"] != "Success":
                raise RuntimeError(f"Remote command {invocation['Status']}: " + invocation["StandardErrorContent"][-4000:]
                                   + invocation["StandardOutputContent"][-4000:])
            return invocation["StandardOutputContent"]
        time.sleep(3)
    raise TimeoutError("Remote command did not finish")


def wait_ssm(instance, timeout=300):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        info = aws("ssm").describe_instance_information(Filters=[{"Key": "InstanceIds", "Values": [instance]}])
        if any(i["PingStatus"] == "Online" for i in info["InstanceInformationList"]):
            return
        time.sleep(5)
    raise TimeoutError(f"SSM did not become ready: {instance}")
