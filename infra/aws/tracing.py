"""Reserve one LangSmith project while run.py holds the frozen run's lock."""
from contextlib import closing
from datetime import datetime
from uuid import uuid4
from zoneinfo import ZoneInfo

from langsmith import Client
from langsmith.utils import LangSmithConflictError, LangSmithNotFoundError

from agent.models import MODELS


def project_intent(plan, created_at):
    date = datetime.fromtimestamp(created_at, ZoneInfo('America/Los_Angeles')).strftime('%m%d%Y')
    stem = f"binder-design-{plan['target']}-{MODELS[plan['model']]['project_label']}-{date}"
    return {'status': 'pending', 'allocation_id': str(uuid4()), 'created_at': created_at,
            'identity': {key: plan.get(key, '') for key in
                         ('account', 'region', 'deployment', 'thread', 'target', 'model')},
            'stem': stem, 'index': 1, 'name': stem}


def reserve_project(state, settings, save):
    """Recover uncertain creates by ownership, never upsert another campaign."""
    record = state.get('tracing_project')
    if record is None or record['status'] == 'ready':
        return  # Frozen legacy runs retain their original routing.
    if not settings.get('LANGSMITH_API_KEY', '').strip():
        raise ValueError('Campaign project creation requires LANGSMITH_API_KEY in the controller secret')
    with closing(Client(api_key=settings['LANGSMITH_API_KEY'],
                api_url=settings.get('LANGSMITH_ENDPOINT') or 'https://api.smith.langchain.com',
                workspace_id=settings.get('LANGSMITH_WORKSPACE_ID') or '',
                auto_batch_tracing=False)) as client:
        routing = {'endpoint': client.api_url, 'requested_workspace_id': client.workspace_id}
        if any(key in record and record[key] != value for key, value in routing.items()):
            raise ValueError('Pending project endpoint/workspace changed; restore the original tracing settings')
        record.update(routing)
        save(state)  # Record the exact candidate before any request can create it.
        ownership = {'allocation_id': record['allocation_id'], 'campaign': record['identity']}
        while True:
            try:
                project = client.read_project(project_name=record['name'])
            except LangSmithNotFoundError:
                try:
                    project = client.create_project(record['name'], metadata=ownership, upsert=False)
                except LangSmithConflictError:
                    # A concurrent creator or an SDK retry after a lost response.
                    # If the read fails, retain this candidate for the next configure.
                    project = client.read_project(project_name=record['name'])
            if project.name != record['name']:
                raise ValueError('LangSmith returned a different project name')
            metadata = (project.extra or {}).get('metadata', {})
            if all(metadata.get(key) == value for key, value in ownership.items()):
                if not project.id or not project.tenant_id:
                    raise ValueError('LangSmith project identity is incomplete')
                record.update(status='ready', id=str(project.id), workspace_id=str(project.tenant_id))
                save(state)
                return
            record['index'] += 1
            record['name'] = record['stem'] + '-' + str(record['index'])
            save(state)


def require_project(state):
    record = state.get('tracing_project')
    if record is not None and record.get('status') != 'ready':
        raise ValueError('Tracing project allocation is pending; rerun configure before acquisition')
