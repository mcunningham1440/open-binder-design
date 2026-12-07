"""Load controller secrets through its instance role and run the project agent."""

import json
import os
from pathlib import Path

import boto3

config = json.loads(Path(".open-binder-design/aws.json").read_text())
secrets = boto3.client("secretsmanager", region_name=config["Region"])
secret = secrets.get_secret_value(SecretId=config["ControllerSecretArn"])
os.environ.update(json.loads(secret["SecretString"]))
from agent.tracing import activate_project
activate_project(config)

from agent.controller import main

main()
