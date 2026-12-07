#!/bin/bash
set -euo pipefail
exec > >(tee -a /var/log/open-binder-design-bootstrap.log) 2>&1
export DEBIAN_FRONTEND=noninteractive
@PACKAGE_GUARD@
sfw apt-get update -q
sfw apt-get install -y --no-install-recommends python3-venv unzip curl
curl -fsSL https://awscli.amazonaws.com/awscli-exe-linux-x86_64-2.31.3.zip -o /tmp/awscliv2.zip
unzip -q /tmp/awscliv2.zip -d /tmp/awscli-install
/tmp/awscli-install/aws/install
rm -rf /tmp/awscli-install /tmp/awscliv2.zip
mkdir -p /opt/open-binder-design/project/.open-binder-design
cd /opt/open-binder-design
aws s3 cp s3://@BUCKET@/bootstrap/@REVISION@/project.tar.gz project.tar.gz --region @REGION@ --only-show-errors
tar -xzf project.tar.gz -C project
rm project.tar.gz
python3 -m venv /opt/open-binder-design/venv
sfw /opt/open-binder-design/venv/bin/pip install -c /opt/open-binder-design/project/infra/image/controller-constraints.txt -e /opt/open-binder-design/project
cat > project/.open-binder-design/aws.json <<'CONFIG'
@CONFIG@
CONFIG
useradd --system --home /opt/open-binder-design/project --shell /usr/sbin/nologin open-binder-design
chown -R open-binder-design:open-binder-design /opt/open-binder-design/project
touch /opt/open-binder-design/controller.ready
