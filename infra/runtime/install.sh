#!/bin/bash
set -euo pipefail
cd /opt/open-binder-design/project
bash infra/image/build/package_guard.sh
# The DLAMI already supplies Docker/NVIDIA runtime; all model images are restored.
if ! python3 -c 'import ensurepip' 2>/dev/null; then
    export DEBIAN_FRONTEND=noninteractive
    sfw apt-get update -q
    sfw apt-get -o DPkg::Lock::Timeout=600 install -y --no-install-recommends python3-venv
fi
python3 -m venv /opt/open-binder-design/service-venv
sfw /opt/open-binder-design/service-venv/bin/pip install 'boto3==1.43.111' 'langsmith==0.14.7' >/tmp/sandbox-pip.log
mkdir -p /opt/open-binder-design/data /opt/open-binder-design-models/campaigns
python3 -m infra.inputs.target
python3 -m infra.checks.fixtures.stage
python3 -m infra.image.esmfold2_patch
python3 -m infra.runtime.register
# Persist the model/workspace disk across host reboot before Docker or the service starts.
MODEL_UUID=$(findmnt -n -o UUID /opt/open-binder-design-models)
if ! grep -q '/opt/open-binder-design-models ' /etc/fstab; then
    printf 'UUID=%s /opt/open-binder-design-models ext4 defaults 0 2\n' "$MODEL_UUID" >> /etc/fstab
fi
mkdir -p /etc/systemd/system/docker.service.d
printf '[Unit]\nRequiresMountsFor=/opt/open-binder-design-models\n' > /etc/systemd/system/docker.service.d/campaign.conf
# Reuse TLS identity/token on updates so in-flight controllers remain connected.
/opt/open-binder-design/service-venv/bin/python - <<'PY'
import json,os,secrets,subprocess
from pathlib import Path
import boto3
base=json.loads(os.environ['OPEN_BINDER_DESIGN_BASE'])
p=Path('/opt/open-binder-design/sandbox.json')
config=json.loads(p.read_text()) if p.exists() else {'token':secrets.token_urlsafe(48)}
config.update(Region=base['Region'],SecretArn=base['SecretArn'],Bucket=base['Bucket'])
config.pop('TracingProject',None)
if 'TracingProject' in base:config['TracingProject']=base['TracingProject']
Path('.open-binder-design').mkdir(exist_ok=True)
Path('.open-binder-design/aws.json').write_text(json.dumps(base))
private_ip=subprocess.check_output(['hostname','-I'],text=True).split()[0]
if not Path('/opt/open-binder-design/server.crt').exists() or config.get('private_ip')!=private_ip:
 subprocess.run(['openssl','req','-x509','-newkey','rsa:3072','-nodes','-days','30',
  '-keyout','/opt/open-binder-design/server.key','-out','/opt/open-binder-design/server.crt',
  '-subj','/CN=open-binder-design-sandbox','-addext','subjectAltName=IP:'+private_ip],check=True,capture_output=True)
config['private_ip']=private_ip
p.write_text(json.dumps(config));p.chmod(0o600)
Path('/opt/open-binder-design/server.key').chmod(0o600)
remote={'endpoint':'https://'+private_ip+':8443','token':config['token'],
 'certificate':Path('/opt/open-binder-design/server.crt').read_text()}
if 'TracingProject' in base:remote['TracingProject']=base['TracingProject']
boto3.client('s3',region_name=base['Region']).put_object(Bucket=base['Bucket'],
 Key=os.environ['CONFIG_KEY'],Body=json.dumps(remote).encode())
PY
cat > /etc/systemd/system/open-binder-design-sandbox.service <<'UNIT'
[Unit]
Description=Open Binder Design private sandbox and GPU job supervisor
After=network-online.target docker.service
Requires=docker.service
RequiresMountsFor=/opt/open-binder-design-models
[Service]
ExecStart=/opt/open-binder-design/service-venv/bin/python -m infra.runtime.sandbox
Restart=always
RestartSec=2
WorkingDirectory=/opt/open-binder-design/project
UMask=0077
[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable open-binder-design-sandbox
systemctl restart open-binder-design-sandbox
sleep 3
systemctl is-active open-binder-design-sandbox
