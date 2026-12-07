"""The two fixed configuration files for Open Binder Design."""
import json
import math
from datetime import datetime
from pathlib import Path
import re
import time
from agent.models import validate_model

ROOT = Path(__file__).resolve().parents[2]
PLAN = ROOT / 'config/experiment.json'


# One GPU per campaign; L40S is restricted to the reviewed 64 GiB host.
GPU_MODELS = {'p5.4xlarge': 'H100', 'g6e.2xlarge': 'L40S'}


def gpu_model(plan):
    instance = plan.get('instance_type')
    if not isinstance(instance, str) or instance not in GPU_MODELS:
        raise ValueError('instance_type must be p5.4xlarge (H100) or g6e.2xlarge (L40S)')
    return GPU_MODELS[instance]


def deployment_id(plan):
    """Omission preserves the original deployment; named deployments are isolated."""
    if 'deployment' not in plan:
        return ''
    value = plan['deployment']
    if not isinstance(value, str) or not re.fullmatch(r'[a-z][a-z0-9-]{0,23}', value):
        raise ValueError('deployment must be 1–24 lowercase letters/digits/hyphens, starting with a letter')
    return value


def deployment_dir(plan, root=ROOT):
    folder = root / '.open-binder-design/deployments' / plan['account'] / plan['region']
    name = deployment_id(plan)
    return folder / 'isolated' / name if name else folder


def gpu_source(plan):
    """An omitted source retains the original On-Demand behavior."""
    source = plan.get('gpu_source', {'type': 'on_demand'})
    if not isinstance(source, dict) or source.get('type') not in ('on_demand', 'capacity_block'):
        raise ValueError('gpu_source.type must be on_demand or capacity_block')
    keys = {'type'} if source['type'] == 'on_demand' else {'type', 'reservation_id'}
    if set(source) != keys:
        raise ValueError('Only capacity_block requires a reservation_id; unknown gpu_source fields are rejected')
    if source['type'] == 'capacity_block' and not re.fullmatch(
            r'cr-(?:[0-9a-f]{8}|[0-9a-f]{17})', str(source['reservation_id'])):
        raise ValueError('Invalid Capacity Block reservation_id')
    return dict(source)


def load_plan():
    from infra.inputs.target import TARGETS

    plan = json.loads(PLAN.read_text())
    deployment_id(plan)
    gpu_model(plan)
    validate_model(plan['model'], plan['bedrock_region'])
    gpu_source(plan)
    evaluation_options(plan)
    archive_only_at(plan)
    archival_reserve_seconds(plan)
    if type(plan['num_designs']) is not int or plan['num_designs'] < 1:
        raise ValueError('num_designs must be a positive integer')
    if plan['target'] not in TARGETS:
        raise ValueError('Unsupported reviewed target: ' + plan['target'])
    if 'evaluation_seconds_per_design_overrides' in plan:
        raise ValueError('evaluation_seconds_per_design_overrides was removed; '
                         'set every target in evaluation_seconds_per_design')
    budgets = {'evaluation_seconds_per_design', 'evaluation_budget_seconds'} & plan.keys()
    if len(budgets) != 1:
        raise ValueError('Select evaluation_seconds_per_design or a frozen evaluation_budget_seconds, not both')
    if 'evaluation_seconds_per_design' in plan:
        rates = plan.pop('evaluation_seconds_per_design')
        if not isinstance(rates, dict) or set(rates) != set(TARGETS):
            raise ValueError('evaluation_seconds_per_design must map every reviewed target name to seconds; '
                             'missing and extra targets are rejected')
        if any(type(seconds) is not int or seconds < 1 for seconds in rates.values()):
            raise ValueError('evaluation_seconds_per_design values must be positive integers')
        # Freeze the total for the requested count, independently of actual submissions.
        # Already-resolved totals retain their original meaning on saved runs.
        plan['evaluation_budget_seconds'] = rates[plan['target']] * plan['num_designs']
    for key in ('design_budget_seconds', 'evaluation_budget_seconds',
                'validation_timeout_seconds', 'instance_lifetime_hours'):
        value = plan[key]
        if isinstance(value, bool) or not math.isfinite(value) or value <= 0:
            raise ValueError(key + ' must be finite and positive')
    if not re.fullmatch(r'[A-Za-z0-9_-]{1,54}', plan['thread']):
        raise ValueError('Invalid experiment thread')
    if not re.fullmatch(r'[a-z0-9_-]+', plan['target']):
        raise ValueError('Invalid target directory')
    if plan['brief_file'] != 'agent/prompts/targets/' + plan['target'] + '.toml':
        raise ValueError('Select the reviewed brief for the configured target')
    zones = plan['availability_zones']
    if not 1 <= len(zones) <= 4 or len(zones) != len(set(zones)):
        raise ValueError('Select one to four distinct availability zones')
    if any(not re.fullmatch(re.escape(plan['region']) + '[a-z]', z) for z in zones):
        raise ValueError('Availability zones must belong to the selected region')
    for key in ('brief_file', 'evaluation_policy'):
        path = ROOT / plan[key]
        if not path.resolve().is_relative_to(ROOT) or not path.is_file():
            raise ValueError('Missing or invalid configuration input: ' + key)
    return plan


def archive_only_at(plan):
    """Explicit reservation-limited trajectory test; the scientific clock is unchanged."""
    if 'archive_only_at' not in plan:
        return None
    value = plan['archive_only_at']
    if not isinstance(value, str):
        raise ValueError('archive_only_at must be an ISO 8601 timestamp with timezone')
    cutoff = datetime.fromisoformat(value)
    if cutoff.tzinfo is None or gpu_source(plan)['type'] != 'capacity_block' or not deployment_id(plan):
        raise ValueError('archive_only_at requires a timezone, named deployment and purchased Capacity Block')
    return cutoff.timestamp()


def archival_reserve_seconds(plan):
    """Time between the partial-run cutoff and the unchanged infrastructure guard."""
    value = plan.get('archival_reserve_seconds', 7200)
    if type(value) is not int or value < 3600:
        raise ValueError('archival_reserve_seconds must be an integer of at least 3600 seconds')
    if 'archival_reserve_seconds' in plan and archive_only_at(plan) is None:
        raise ValueError('archival_reserve_seconds requires archive_only_at')
    return value


def admission_seconds(plan, now=None):
    """Use the frozen cutoff for trajectory tests; keep full-run admission unchanged."""
    cutoff = archive_only_at(plan)
    if plan.get('evaluation_queue'):
        return evaluation_reserve(plan) + 600
    if plan.get('evaluation_mode') == 'deferred':
        return plan['design_budget_seconds'] + evaluation_reserve(plan)
    if cutoff is None:
        archival_reserve_seconds(plan)
        return plan['design_budget_seconds'] + plan['evaluation_budget_seconds'] + 900
    now = time.time() if now is None else now
    if cutoff <= now:
        raise ValueError('Archival-only cutoff has already passed')
    return cutoff - now + archival_reserve_seconds(plan)


def evaluation_reserve(plan):
    value = plan.get('evaluation_archival_reserve_seconds', 2700)
    if type(value) is not int or value < 900:
        raise ValueError('evaluation_archival_reserve_seconds must be at least 900')
    return value


def evaluation_options(plan):
    from infra.inputs.target import TARGETS
    if plan.get('evaluation_mode', 'immediate') not in ('immediate', 'deferred'):
        raise ValueError('evaluation_mode must be immediate or deferred')
    evaluation_reserve(plan)
    if plan.get('archive_only_at') and (plan.get('evaluation_queue') or plan.get('evaluation_mode') == 'deferred'):
        raise ValueError('Early cancellation and deferred final evaluation are distinct modes')
    if 'evaluation_stop_at' in plan:
        stop = datetime.fromisoformat(plan['evaluation_stop_at'])
        if stop.tzinfo is None:
            raise ValueError('evaluation_stop_at requires a timezone')
    if 'evaluation_queue' not in plan:
        return
    queue = plan['evaluation_queue']
    if not isinstance(queue, list) or not 1 <= len(queue) <= 30 or plan.get('evaluation_mode') == 'deferred':
        raise ValueError('Evaluation-only queues require 1–30 requests and cannot defer design')
    from infra.runtime.evaluation.request import location
    seen = set()
    for item in queue:
        if set(item) - {'target', 'request', 'additional_seconds_per_design'} or item['target'] not in TARGETS:
            raise ValueError('Invalid evaluation queue entry')
        location(item['request'])
        if item['request']['sha256'] in seen:
            raise ValueError('Duplicate evaluation request')
        seen.add(item['request']['sha256'])
        extra = item.get('additional_seconds_per_design', 0)
        if type(extra) is not int or extra < 0:
            raise ValueError('Additional evaluation seconds per requested design must be a nonnegative integer')


def evaluation_policy(plan=None):
    from infra.inputs.target import TARGETS, TARGET_COPIES

    plan = load_plan() if plan is None else plan
    policy = json.loads((ROOT / plan['evaluation_policy']).read_text())
    if {'num_designs', 'evaluation_budget_seconds', 'evaluation_seconds_per_design',
            'evaluation_seconds_per_design_overrides'} & policy.keys():
        raise ValueError('Design count and budget belong only in experiment.json')
    if (policy['models'] != ['fast', 'full', 'protenix'] or 'seeds' in policy
            or type(policy.get('seed_count')) is not int or policy['seed_count'] != 5
            or policy.get('seed_generation') != 'random_after_submission'):
        raise ValueError('Keep three predictors and five private seeds generated after submission')
    accession, start, end, _, _ = TARGETS[plan['target']]
    copies = TARGET_COPIES[plan['target']]
    reference = None
    if copies > 1:
        assembly = json.loads((ROOT / 'targets' / plan['target'] / 'scoring_assembly.json').read_text())
        if assembly['target_copies'] != copies:
            raise ValueError('Target assembly copy count is inconsistent')
        reference = assembly['reference']
    return {**policy, 'target_copies': copies, 'target_reference': reference,
            'target': f"{plan['target'].upper()} {accession} residues {start}-{end}",
            'num_designs': plan['num_designs'],
            'evaluation_budget_seconds': plan['evaluation_budget_seconds']}
