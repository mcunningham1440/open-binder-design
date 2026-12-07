"""Use the frozen campaign project after loading deployment credentials."""
import os
from uuid import UUID


def activate_project(config):
    record = config.get('TracingProject')
    if record is None:
        return  # Existing runs and explicit diagnostic controls keep their routing.
    if record.get('status') != 'ready':
        raise ValueError('Campaign tracing project is not ready')
    UUID(record['id'])
    UUID(record['workspace_id'])
    os.environ.update(LANGSMITH_PROJECT=record['name'], LANGSMITH_ENDPOINT=record['endpoint'],
                      LANGSMITH_WORKSPACE_ID=record['workspace_id'])
