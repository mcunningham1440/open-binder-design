"""Trusted systemd entry point; keep credentials outside all agent containers."""
import json
import os
from pathlib import Path
import boto3
config=json.loads(Path('.open-binder-design/aws.json').read_text())
secret=boto3.client('secretsmanager',region_name=config['Region']).get_secret_value(SecretId=config['ControllerSecretArn'])
os.environ.update(json.loads(secret['SecretString']))
from agent.tracing import activate_project
activate_project(config)
from agent.supervisor import main
main()
