#!/bin/bash
set -euo pipefail
exec > >(tee -a /var/log/open-binder-design-retention-bootstrap.log) 2>&1
@PACKAGE_GUARD@
sfw apt-get update -q
sfw apt-get install -y --no-install-recommends python3-venv unzip curl
curl -fsSL https://awscli.amazonaws.com/awscli-exe-linux-x86_64-2.31.3.zip -o /tmp/awscli.zip
unzip -q /tmp/awscli.zip -d /tmp/archive-awscli
/tmp/archive-awscli/aws/install
rm -rf /tmp/archive-awscli /tmp/awscli.zip
python3 -m venv /opt/open-binder-design-retention-venv
sfw /opt/open-binder-design-retention-venv/bin/pip install 'boto3==1.43.111' 'numpy==2.5.4' 'biopython==1.88'
mkdir -p /opt/open-binder-design-retention /var/lib/open-binder-design-retention
# This bounded batch service stops its host on exit. Package upgrades must
# defer its restart until the next normal boot rather than interrupt the pass.
mkdir -p /etc/needrestart/conf.d
cat > /etc/needrestart/conf.d/open-binder-design-retention.conf <<'PERL'
$nrconf{override_rc}{qr(^open-binder-design-retention(?:\.service)?$)} = 0;
PERL
cat > /opt/open-binder-design-retention-start <<'SCRIPT'
#!/bin/bash
set -euo pipefail
cd /opt/open-binder-design-retention
aws s3 cp --only-show-errors s3://@BUCKET@/maintenance/source/current.json /tmp/archive-source.json --region @REGION@
/opt/open-binder-design-retention-venv/bin/python - <<'PY'
import boto3,hashlib,json,tarfile,io
from pathlib import Path
r=json.loads(Path('/tmp/archive-source.json').read_text())
data=boto3.client('s3',region_name='@REGION@').get_object(Bucket='@BUCKET@',Key=r['key'])['Body'].read()
assert hashlib.sha256(data).hexdigest()==r['sha256']
with tarfile.open(fileobj=io.BytesIO(data),mode='r:gz') as tar:
    tar.extractall('.',filter='data')
# Canonical bundles use mtime=0. A same-size source edit must not reuse the
# preceding release's timestamp/size-valid bytecode.
for cached in Path('.').rglob('*.pyc'):
    cached.unlink()
PY
export PYTHONPATH=/opt/open-binder-design-retention
export PYTHONDONTWRITEBYTECODE=1
exec /opt/open-binder-design-retention-venv/bin/python -m infra.runtime.retention_worker @REGION@
SCRIPT
chmod 755 /opt/open-binder-design-retention-start
cat > /etc/systemd/system/open-binder-design-retention.service <<'UNIT'
[Unit]
Description=Bounded project archive processing
After=network-online.target
Wants=network-online.target
[Service]
Type=oneshot
ExecStart=/opt/open-binder-design-retention-start
TimeoutStartSec=20h
ExecStopPost=/sbin/shutdown -h now
[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable open-binder-design-retention.service
systemctl start --no-block open-binder-design-retention.service
