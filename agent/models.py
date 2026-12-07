"""The reviewed Bedrock controller models; no provider/plugin discovery."""
import json
import os
from pathlib import Path

DEFAULT_MODEL = 'us.moonshotai.kimi-k3'
MODELS = {
    DEFAULT_MODEL: {'name': 'Kimi K3', 'project_label': 'kimi-k3', 'replay_reasoning': True, 'timer_role': 'system'},
    'us.moonshotai.kimi-k3.1': {'name': 'Kimi K3.1', 'project_label': 'kimi-k3.1', 'replay_reasoning': True, 'timer_role': 'system'},
    'us.zai.glm-5.3': {'name': 'GLM-5.3', 'project_label': 'glm5.3', 'replay_reasoning': True, 'timer_role': 'user'},
}
REGIONS = ('us-east-1', 'us-east-2', 'us-west-2')
PLAN = Path(__file__).resolve().parents[1] / 'config/experiment.json'


def validate_model(model_id, region=None):
    if model_id not in MODELS:
        raise ValueError('Unsupported controller model; select ' + ' or '.join(MODELS))
    if region is not None and region not in REGIONS:
        raise ValueError('Unsupported Bedrock source region; select ' + ', '.join(REGIONS))
    return MODELS[model_id]


def settings():
    """Deployment environment wins; otherwise use the reviewed experiment."""
    plan = json.loads(PLAN.read_text())
    model_id = os.environ.get('BEDROCK_MODEL_ID') or plan['model']
    region = os.environ.get('BEDROCK_REGION') or plan['bedrock_region']
    validate_model(model_id, region)
    return model_id, region


def chat_model(model_id, region=None, **clients):
    from botocore.config import Config
    from agent.bedrock import ControllerBedrock

    region = region or settings()[1]
    validate_model(model_id, region)
    return ControllerBedrock(
        model=model_id, region_name=region, disable_streaming=True,
        additional_model_request_fields={'reasoning_effort': 'max'}, max_tokens=65536,
        config=Config(connect_timeout=10, read_timeout=240,
                      retries={'max_attempts': 2, 'mode': 'standard'}), **clients)


def model_resources(account, region, model_ids=tuple(MODELS)):
    """Exact US inference profiles and their three routing destinations."""
    resources = []
    for model_id in model_ids:
        validate_model(model_id, region)
        resources.append(f'arn:aws:bedrock:{region}:{account}:inference-profile/{model_id}')
        resources += [f'arn:aws:bedrock:{destination}::foundation-model/{model_id.removeprefix("us.")}'
                      for destination in REGIONS]
    return resources
