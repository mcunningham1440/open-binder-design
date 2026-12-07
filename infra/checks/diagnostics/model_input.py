"""Capture the remote scientific agent's assembled input locally, before any API call."""
import argparse
from importlib.metadata import version
import hashlib
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
from unittest.mock import patch

from langgraph.checkpoint.sqlite import SqliteSaver
from langsmith import tracing_context

from agent import controller
from agent.sandbox import RemoteSandbox
from agent.supervisor import CONTINUE
from agent.models import DEFAULT_MODEL, MODELS


class Captured(BaseException):
    """End the graph at the SDK call boundary, without a fabricated model response."""


class OfflineSandbox(RemoteSandbox):
    def __init__(self):
        self.thread_id = 'model-input-capture'
        self.config = {}
        self.deadline = None

    def call(self, operation, **params):
        if operation == 'job_notices':
            return {'jobs': [], 'more': False}
        raise RuntimeError('Capture must not execute sandbox operations: ' + operation)


def capture(budget_seconds, elapsed_seconds, user_message, prompt_sections=None, num_designs=None,
            region='us-west-2', model_id=DEFAULT_MODEL):
    payload = None

    def create(**kwargs):
        nonlocal payload
        payload = kwargs
        raise Captured()

    # Keep the real Bedrock model class: Deep Agents resolves profiles from it.
    # Only its final SDK client is replaced; no credentials/configuration are loaded.
    model = controller.chat_model(model_id, region=region,
        client=SimpleNamespace(invoke_model=create), bedrock_client=SimpleNamespace())
    now = 1800000000.0
    timing = controller.ThreadTiming(budget_seconds=budget_seconds, started_at=now - elapsed_seconds)
    with tempfile.TemporaryDirectory(prefix='open-binder-design-input-') as temporary:
        workspace = Path(temporary)
        with SqliteSaver.from_conn_string(str(workspace / 'checkpoints.sqlite')) as saver, \
                patch('socket.socket.connect', side_effect=RuntimeError('Network access is disabled during capture')):
            agent = controller.build_agent(
                model, saver, OfflineSandbox(), prompt_sections,
                budget_seconds=budget_seconds, num_designs=num_designs,
            )
            with tracing_context(enabled=False), patch.object(controller.time, 'time', return_value=now):
                try:
                    agent.invoke(
                        {'messages': [{'role': 'user', 'content': user_message}]},
                        config={'configurable': {'thread_id': 'model-input-capture'}, 'recursion_limit': 10},
                        context=timing, durability='sync',
                    )
                except Captured:
                    pass
    if payload is None:
        raise RuntimeError('The agent did not reach the model-call boundary')
    return {'model': payload['modelId'], **json.loads(payload['body'])}


def system_text(payload):
    """Render the stable authored system prefix; the timer stays in request JSON."""
    messages = [m for m in payload['messages'] if m['role'] == 'system'
                and not (isinstance(m['content'], str) and m['content'].startswith('<run_timer>\n'))]
    if len(messages) != 1:
        raise ValueError('Expected one assembled system message')
    content = messages[0]['content']
    if isinstance(content, str):
        return content
    if any(block.get('type') != 'text' for block in content):
        raise ValueError('System message contains non-text blocks')
    return ''.join(block['text'] for block in content)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=controller.PROJECT_ROOT / '.open-binder-design/model-input')
    parser.add_argument('--budget-seconds', type=float, default=86400)
    parser.add_argument('--elapsed-seconds', type=float, default=0)
    parser.add_argument('--message-file', type=Path, help='Override the default launch message')
    parser.add_argument('--brief-file', type=Path)
    parser.add_argument('--num-designs', type=int)
    parser.add_argument('--region', default='us-west-2')
    parser.add_argument('--model', choices=MODELS, default=DEFAULT_MODEL)
    args = parser.parse_args()
    if args.num_designs is None:
        args.num_designs = controller.load_plan()['num_designs']
    if not 0 <= args.elapsed_seconds < args.budget_seconds:
        raise ValueError('Elapsed seconds must be nonnegative and less than the budget')
    if args.output.exists():
        raise ValueError('Output must be a new directory')
    message = args.message_file.read_text() if args.message_file else controller.DEFAULT_LAUNCH_MESSAGE
    sections = controller.tomllib.loads(args.brief_file.read_text()) if args.brief_file else None
    payload = capture(args.budget_seconds, args.elapsed_seconds, message, sections, args.num_designs, args.region, args.model)
    text = system_text(payload)
    args.output.mkdir(parents=True)
    (args.output / 'system-prompt.txt').write_text(text)
    (args.output / 'model-request.json').write_text(json.dumps(payload, indent=2) + '\n')
    schemas = payload.get('tools', [])
    (args.output / 'tool-schemas.json').write_text(json.dumps(schemas, indent=2) + '\n')
    (args.output / 'supervisor-continuation.txt').write_text(CONTINUE)
    authored = controller.remote_system_prompt(sections, budget_seconds=args.budget_seconds, num_designs=args.num_designs)
    metadata = {
        'capture': 'Real remote build_agent graph; Bedrock InvokeModel call intercepted before network',
        'region': args.region, 'model': payload['model'],
        'budget_seconds': args.budget_seconds, 'elapsed_seconds': args.elapsed_seconds,
        'num_designs': args.num_designs,
        'launch_message': 'Supplied message file' if args.message_file else 'Default controller launch message',
        'system_starts_with_authored_brief': text.startswith(authored),
        'timer_location': 'Trailing request-only ' + payload['messages'][-1]['role'] + ' message',
        'system_text_sha256': hashlib.sha256(text.encode()).hexdigest(),
        'system_text_rendering': 'Text content blocks concatenated without inserting characters; JSON preserves block boundaries',
        'versions': {name: version(name) for name in ('deepagents', 'langchain', 'langchain-core', 'langchain-aws', 'langgraph', 'langgraph-checkpoint-sqlite', 'langsmith')},
        'source_sha256': {path: hashlib.sha256((controller.PROJECT_ROOT / path).read_bytes()).hexdigest()
                          for path in ('infra/checks/diagnostics/model_input.py', 'agent/controller.py', 'agent/bedrock.py', 'agent/models.py', 'agent/sandbox.py', 'agent/supervisor.py', 'agent/prompts/remote_controller.txt', 'agent/prompts/targets/trem2.toml', 'pyproject.toml')},
    }
    (args.output / 'capture.json').write_text(json.dumps(metadata, indent=2) + '\n')
    print('Captured', len(text), 'system characters and', len(schemas), 'tool schemas at', args.output)


if __name__ == '__main__':
    main()
