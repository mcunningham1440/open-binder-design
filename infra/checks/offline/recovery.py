"""Offline deployed-controller integration; intercepted Bedrock and sandbox HTTPS transports."""
import asyncio
from contextlib import redirect_stdout
from concurrent.futures import ThreadPoolExecutor
import hashlib
import io
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tarfile
import tempfile
import time
from types import SimpleNamespace
from unittest.mock import patch

from botocore.exceptions import ClientError, EndpointConnectionError, ReadTimeoutError
from deepagents.backends import FilesystemBackend
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver
from langsmith import Client, trace, tracing_context
from langchain_core.tracers.langchain import wait_for_all_tracers

from agent import controller, supervisor
from agent.models import DEFAULT_MODEL, MODELS
from agent.sandbox import RPC_CONTEXT, RemoteSandbox
from infra.checks.diagnostics.caching import cache_indices, unmarked
from infra.checks.diagnostics.model_input import OfflineSandbox, system_text, capture
from infra.checks.fixtures.controller_deadline import MARKER, delayed_invoke
from infra.inputs import config as experiment
from infra.runtime import sandbox


def check(error, full_budget=False, model_id=DEFAULT_MODEL):
    requests = []
    registrations = []
    submissions = []
    archives = []
    with tempfile.TemporaryDirectory(prefix='open-binder-design-recovery-') as directory:
        root = Path(directory)
        # Exercise the production RemoteSandbox client, including request identities,
        # while intercepting HTTPS before any network or actual GPU execution.
        (root / 'sandbox.json').write_text(json.dumps({'endpoint': 'https://sandbox.invalid',
            'certificate': '', 'token': 'offline-placeholder'}))

        def sandbox_response(request, **kwargs):
            operation = request.full_url.rsplit('/', 1)[-1]
            params = json.loads(request.data)
            assert params['thread_id'] == 'recovery'
            if operation == 'register':
                timing = (params['started_at'], params['budget_seconds'])
                assert not registrations or timing == registrations[0]
                registrations.append(timing)
                result = {'deadline': sum(timing)}
            elif operation == 'submit':
                assert params['request_id'] and params['job_name'] == 'recovery-probe'
                submissions.append(params)
                result = {'id': 'offline-job', 'state': 'queued'}
            elif operation == 'finalize':
                assert params['archive_scope'] == 'submission'
                archives.append(params)
                result = {'artifact': 'offline://recovery/archive'}
            elif operation == 'job_notices':
                assert kwargs['timeout'] == 2
                result = {'jobs': [], 'more': False}
            else:
                raise AssertionError('Unexpected sandbox operation: ' + operation)
            return io.BytesIO(json.dumps(result).encode())

        def invoke_model(**request):
            assert request['modelId'] == model_id
            requests.append(json.loads(request['body']))
            if len(requests) == 2:
                raise error
            if full_budget and len(requests) == 8:
                raise controller.CampaignDeadlineExceeded('Offline control deadline')
            reasoning_key = 'reasoning' if MODELS[model_id]['replay_reasoning'] else 'reasoning_content'
            message={'role':'assistant','content':'Completed.', reasoning_key:'Offline control reasoning.'}
            if len(requests)==1:
                message.update(content=None,tool_calls=[{'id':'submit-once','type':'function','function':{
                    'name':'submit_gpu_job','arguments':json.dumps({'job_name':'recovery-probe','environment':'esmfold2',
                        'command':'echo durable','timeout_seconds':30})}}])
            result={'choices':[{'message':message,'finish_reason':'tool_calls' if len(requests)==1 else 'stop'}],
                'usage':{'prompt_tokens':100,'completion_tokens':1,'total_tokens':101,
                    'prompt_tokens_details':{'cached_tokens':80,'cache_write_tokens':10},
                    'completion_tokens_details':{'reasoning_tokens':1}}}
            return {'body':io.BytesIO(json.dumps(result).encode())}
        model = controller.chat_model(model_id, region='us-west-2',
            client=SimpleNamespace(invoke_model=invoke_model), bedrock_client=SimpleNamespace())
        config = root / 'config.json'
        config.write_text(json.dumps({'thread': 'recovery',
                                     'budget_seconds': 120, 'continuations': 0,
                                     'require_full_budget': full_budget}))
        client = SimpleNamespace(flush=lambda **kwargs: None)
        with patch.object(controller, 'STATE_DIR', root), patch.object(supervisor, 'STATE_DIR', root), \
                patch.object(controller, 'configure', return_value=(model_id, 'offline')), \
                patch.object(controller, 'settings', return_value=(model_id, 'us-west-2')), \
                patch.object(controller, 'chat_model', return_value=model), \
                patch.object(controller, 'Client', return_value=client), \
                patch('urllib.request.urlopen', side_effect=sandbox_response), \
                patch.object(controller, 'tracing_context', side_effect=lambda **kwargs: tracing_context(enabled=False)), \
                patch('socket.socket.connect', side_effect=AssertionError('Network forbidden during offline integration')):
            state = supervisor.supervise(config)
        assert state['status'] == ('expired' if full_budget else 'completed')
        assert sum(e['kind'] == 'retry' for e in state['events']) == 1
        assert len(requests) == (8 if full_budget else 3)
        assert len(submissions) == 1 and len(registrations) == (7 if full_budget else 2) and len(archives) == 1
        if full_budget:
            assert state['continuation'] > 4, 'Full campaigns must survive the old continuation cap'
        assert state['archive']['artifact'] == 'offline://recovery/archive'
        assert not (root / 'workspaces').exists()
        with SqliteSaver.from_conn_string(str(root / 'checkpoints.sqlite')) as saver:
            graph = controller.build_agent(model, saver, controller.configured_sandbox(root, 'recovery'),
                                           budget_seconds=120)
            messages = graph.get_state({'configurable': {'thread_id': 'recovery'}}).values['messages']
        assert sum(getattr(m, 'tool_call_id', None) == 'submit-once' for m in messages) == 1
        assert sum(m.id == 'supervisor-recovery-0' for m in messages) == 1
        assert next(m for m in messages if m.id == 'supervisor-recovery-0').content == controller.DEFAULT_LAUNCH_MESSAGE
        timer = json.loads((root / 'timers/recovery.json').read_text())
        assert timer['budget_seconds'] == 120
        assert json.loads((root / 'models/recovery.json').read_text()) == {'model': model_id, 'region': 'us-west-2'}
        for request in requests:
            text = json.dumps(request['messages'])
            assert text.count('<run_timer>\\n') == 1 and text.count('</run_timer>') == 1
            assert request['reasoning_effort']=='max' and request['max_tokens']==65536
            assert request['prompt_cache_options']=={'mode':'explicit','ttl':'30m'}
            assert '<run_timer>' in request['messages'][-1]['content']
            assert request['messages'][-1]['role'] == MODELS[model_id]['timer_role']
            assert all('<run_timer>\\n' not in json.dumps(m) for m in request['messages'][:-1])
        assert all('<run_timer>\\n' not in json.dumps(m.content) for m in messages)
        for request in requests[1:]:
            submitted = next(m for m in request['messages'] if m.get('tool_calls'))
            assert submitted['role'] == 'assistant' and submitted['content'] is None
            assert (submitted.get('reasoning') == 'Offline control reasoning.') == MODELS[model_id]['replay_reasoning']
            call = submitted['tool_calls'][0]
            assert call['id'] == 'submit-once' and call['function']['name'] == 'submit_gpu_job'
            assert json.loads(call['function']['arguments'])['job_name'] == 'recovery-probe'
            result = next(m for m in request['messages'] if m['role'] == 'tool')
            assert result['tool_call_id'] == 'submit-once'
        last_model=next(m for m in reversed(messages) if getattr(m,'usage_metadata',None))
        assert last_model.usage_metadata['input_token_details']=={'cache_read':80,'cache_creation':10}
        assert last_model.usage_metadata['output_token_details'] == {'reasoning': 1}
        reasoning_key = 'reasoning' if MODELS[model_id]['replay_reasoning'] else 'reasoning_content'
        assert last_model.additional_kwargs[reasoning_key] == 'Offline control reasoning.'
        assert last_model.response_metadata['model_provider'] == 'amazon_bedrock'
        return {'model': model_id, 'exception': type(error).__name__, 'requests': len(requests), 'tool_results': 1,
                'input_messages': 1, 'timer_preserved': True, 'remote_submissions': len(submissions),
                'remote_archive': True, 'status': state['status']}


def check_tool_identity(model_id, *, uncertain=False, asynchronous=False):
    """Real graph/checkpoints/worker receipts and CPU shells; model/HTTPS intercepted."""
    class ControllerStopped(BaseException):
        pass

    with tempfile.TemporaryDirectory(prefix='open-binder-design-tool-identity-') as directory:
        root = Path(directory)
        timing = controller.ThreadTiming(budget_seconds=120)
        backend_config = {'endpoint': 'https://sandbox.invalid', 'certificate': '', 'token': 'offline-placeholder'}
        config = {'configurable': {'thread_id': 'identity-control'}}
        requests, attempts, effects, snapshots = [], [], [], []
        interrupted = False
        artifact, first, second = [root / name for name in ('artifact.txt', 'first.txt', 'second.txt')]
        original_dispatch, original_transfer = sandbox.dispatch, sandbox.transfer

        def execute(thread, command, timeout=120, stdin='', *, output_limit=2 * 1024 * 1024):
            result = subprocess.run(['bash', '-e', '-c', command], input=stdin, text=True,
                capture_output=True, timeout=timeout, cwd=root,
                env={**os.environ, 'PATH': str(Path(sys.executable).parent) + os.pathsep + os.environ.get('PATH', '')})
            return {'output': result.stdout + result.stderr, 'exit_code': result.returncode, 'truncated': False}

        def transfer(thread, path, content=None):
            nonlocal interrupted
            result = original_transfer(thread, path, content)
            if uncertain and content is not None and not interrupted:
                interrupted = True
                # The file was written, but the worker did not save a result receipt.
                raise ControllerStopped('Offline worker stopped before saving receipt')
            return result

        def dispatch(operation, params):
            if params.get('request_id'):
                effects.append((operation, params['request_id']))
            return original_dispatch(operation, params)

        def sandbox_response(request, **kwargs):
            nonlocal interrupted
            operation = request.full_url.rsplit('/', 1)[-1]
            params = json.loads(request.data)
            if params.get('request_id'):
                attempts.append((operation, params['request_id']))
            result = sandbox.durable_dispatch(operation, params)
            if operation == 'upload' and not interrupted:
                interrupted = True
                # The worker saved success, but the controller never checkpointed the result.
                raise ControllerStopped('Offline controller stopped after remote side effect')
            return io.BytesIO(json.dumps(result).encode())

        def invoke_model(**request):
            requests.append(json.loads(request['body']))
            calls = []
            if len(requests) == 1:
                calls = [('reused-id', 'write_file', {'file_path': str(artifact), 'content': 'control'})]
            elif len(requests) in (2, 3):
                calls = [('reused-id', 'execute', {'command': 'printf x >> ' + shlex.quote(str(first))})]
                if len(requests) == 2:
                    # Separate calls in one assistant message must also have independent receipts.
                    calls.append(('sibling-id', 'execute', {'command': 'printf y >> ' + shlex.quote(str(second))}))
            message = {'role': 'assistant', 'content': None if calls else 'Control complete.'}
            if calls:
                message['tool_calls'] = [{'id': id_, 'type': 'function', 'function': {
                    'name': name, 'arguments': json.dumps(args)}} for id_, name, args in calls]
            return {'body': io.BytesIO(json.dumps({'choices': [{'message': message,
                'finish_reason': 'tool_calls' if calls else 'stop'}],
                'usage': {'prompt_tokens': 100, 'completion_tokens': 1, 'total_tokens': 101}}).encode())}

        def build(saver):
            # New model/backend/graph objects on resume; only SQLite identity survives.
            model = controller.chat_model(model_id, region='us-west-2',
                client=SimpleNamespace(invoke_model=invoke_model), bedrock_client=SimpleNamespace())
            backend = RemoteSandbox(backend_config, 'identity-control')
            backend.register(timing)
            return controller.build_agent(model, saver, backend, budget_seconds=120)

        async def ainvoke(value):
            async with AsyncSqliteSaver.from_conn_string(str(root / 'checkpoints.sqlite')) as saver:
                graph = build(saver)
                try:
                    return await graph.ainvoke(value, config=config, context=timing)
                finally:
                    snapshots.append(await graph.aget_state(config))

        def invoke(value):
            if asynchronous:
                return asyncio.run(ainvoke(value))
            with SqliteSaver.from_conn_string(str(root / 'checkpoints.sqlite')) as saver:
                graph = build(saver)
                try:
                    return controller.invoke_turns(graph, value, {**config, 'recursion_limit': 100}, timing)
                finally:
                    snapshots.append(graph.get_state(config))

        with patch.object(sandbox, 'ROOT', root / 'worker'), patch.object(sandbox, 'execute', side_effect=execute), \
                patch.object(sandbox, 'transfer', side_effect=transfer), patch.object(sandbox, 'dispatch', side_effect=dispatch), \
                patch('urllib.request.urlopen', side_effect=sandbox_response), tracing_context(enabled=False), \
                patch('socket.socket.connect', side_effect=AssertionError('Network forbidden during offline integration')):
            sandbox.initialize_state()
            try:
                invoke({'messages': [('user', 'Run the labelled offline identity control.')]})
            except ControllerStopped:
                pass
            else:
                raise AssertionError('Expected interruption before the tool result checkpoint')
            saved = snapshots[0].values['messages'][-1]
            assert isinstance(saved, AIMessage) and saved.id and snapshots[0].next
            assert artifact.read_text() == 'control' and len(effects) == 2
            assert RPC_CONTEXT.get() is None
            sandbox.initialize_state()  # Reopen the durable worker receipts too.
            result = invoke(None)
            assert RPC_CONTEXT.get() is None
            assert len(requests) == 4, 'Resume must not regenerate the interrupted assistant response'
            assert attempts[:2] == attempts[2:4], 'Checkpoint retry changed its remote receipts'
            assert len(attempts) == 7 and len(effects) == 5, (
                f'Expected seven attempts and five independent effects; got {len(attempts)} and {len(effects)}')
            assert len({key for _, key in effects}) == 5
            assert artifact.read_text() == 'control' and first.read_text() == 'xx' and second.read_text() == 'y'
            messages = result['messages']
            assistants = [m for m in messages if isinstance(m, AIMessage)]
            assert assistants[0].id == saved.id and len({m.id for m in assistants}) == 4
            assert [m.tool_calls[0]['id'] for m in assistants[:-1]] == ['reused-id'] * 3
            tool_results = [m for m in messages if isinstance(m, ToolMessage)]
            assert len(tool_results) == 4
            assert (tool_results[0].status == 'error') == uncertain
            if uncertain:
                assert 'uncertain or still running' in tool_results[0].content
            assert all(m.status == 'success' for m in tool_results[1:])
            with sandbox.database() as db:
                rows = list(db.execute('SELECT state FROM requests'))
            assert len(rows) == 5 and sum(r['state'] == 'running' for r in rows) == int(uncertain)
        return {'model': model_id, 'async': asynchronous, 'uncertain_receipt': uncertain,
                'assistant_id_preserved': True, 'rpc_attempts': len(attempts), 'remote_effects': len(effects),
                'reused_labels_independent': True, 'same_arguments_on_new_turn_execute_again': True}


def check_job_notices(model_id, *, asynchronous=False):
    """Real graph/SQLite/CPU work; provider and HTTPS transports intercepted."""
    with tempfile.TemporaryDirectory(prefix='open-binder-design-job-notices-') as directory:
        root = Path(directory)
        timing = controller.ThreadTiming(budget_seconds=120)
        config = {'configurable': {'thread_id': 'failure-control'}}
        backend_config = {'endpoint': 'https://sandbox.invalid', 'certificate': '', 'token': 'offline-control'}
        requests, snapshots, lookups = [], [], []
        jobs = []

        def finish(job, state, code):
            with sandbox.database() as db:
                db.execute('UPDATE jobs SET state=?,exit_code=?,finished=? WHERE id=?',
                           (state, code, controller.time.time(), job))

        def execute(thread, command, timeout=120, **_):
            result = subprocess.run(['bash', '-e', '-c', command], cwd=root,
                                    capture_output=True, text=True, timeout=timeout)
            # Both kinds of completion can arrive during unrelated CPU work.
            finish(jobs[0], 'failed', 7)
            finish(jobs[2], 'succeeded', 0)
            return {'output': result.stdout, 'exit_code': result.returncode, 'truncated': False}

        def sandbox_response(request, **kwargs):
            operation = request.full_url.rsplit('/', 1)[-1]
            params = json.loads(request.data)
            if operation == 'job_notices':
                assert kwargs['timeout'] == 2 and 'request_id' not in params
                lookups.append(params['notified_ids'])
                if len(lookups) == 4:
                    raise TimeoutError('Offline lookup outage')
            if operation == 'status' and params['job_id'] in jobs[4:7]:
                finish(params['job_id'], 'succeeded', 0)
            result = sandbox.durable_dispatch(operation, params)
            if operation == 'status' and params['job_id'] == jobs[6]:
                raise TimeoutError('Offline lost successful status reply')
            if operation == 'status' and params['job_id'] == jobs[7]:
                assert result['state'] == 'queued'
                # A nonterminal response must not suppress a later success.
                finish(jobs[7], 'succeeded', 0)
            return io.BytesIO(json.dumps(result).encode())

        def invoke_model(**request):
            requests.append(json.loads(request['body']))
            turn = len(requests)
            if turn in (2, 7):
                raise ReadTimeoutError(endpoint_url='https://offline.invalid')
            if turn == 3:
                # A second failure arrives after the lookup: do not acknowledge it
                # along with the first; it must survive an outage on the next turn.
                finish(jobs[1], 'interrupted', None)
                finish(jobs[3], 'succeeded', 0)
            message = {'role': 'assistant', 'content': 'Offline control complete.'}
            if turn in (1, 3, 4):
                message.update(content=None, tool_calls=[{'id': 'cpu-' + str(turn), 'type': 'function',
                    'function': {'name': 'execute', 'arguments': json.dumps({'command': 'echo once >> effects.txt'})}}])
            if turn == 6:
                message.update(content=None, tool_calls=[
                    {'id': 'status-' + str(index), 'type': 'function', 'function': {
                        'name': 'gpu_job_status', 'arguments': json.dumps({
                            'job_id': jobs[index], 'wait_seconds': wait})}}
                    for index, wait in ((4, 300), (5, 0), (6, 300), (7, 0))])
            return {'body': io.BytesIO(json.dumps({'choices': [{'message': message, 'finish_reason':
                'tool_calls' if message.get('tool_calls') else 'stop'}],
                'usage': {'prompt_tokens': 100, 'completion_tokens': 1}}).encode())}

        def build(saver):
            model = controller.chat_model(model_id, region='us-west-2',
                client=SimpleNamespace(invoke_model=invoke_model), bedrock_client=SimpleNamespace())
            backend = RemoteSandbox(backend_config, 'failure-control')
            backend.register(timing)
            return controller.build_agent(model, saver, backend, budget_seconds=120)

        async def ainvoke(value):
            async with AsyncSqliteSaver.from_conn_string(str(root / 'checkpoints.sqlite')) as saver:
                graph = build(saver)
                try:
                    return await graph.ainvoke(value, config=config, context=timing, durability='sync')
                finally:
                    snapshots.append(await graph.aget_state(config))

        def invoke(value):
            if asynchronous:
                return asyncio.run(ainvoke(value))
            with SqliteSaver.from_conn_string(str(root / 'checkpoints.sqlite')) as saver:
                graph = build(saver)
                try:
                    return graph.invoke(value, config=config, context=timing, durability='sync')
                finally:
                    snapshots.append(graph.get_state(config))

        with patch.object(sandbox, 'ROOT', root / 'worker'), patch.object(sandbox, 'execute', side_effect=execute), \
                patch.object(sandbox, 'docker', side_effect=AssertionError('Job notices must not call Docker')), \
                patch('urllib.request.urlopen', side_effect=sandbox_response), tracing_context(enabled=False), \
                patch('socket.socket.connect', side_effect=AssertionError('Offline integration forbids network')):
            sandbox.initialize_state()
            sandbox.dispatch('register', {'thread_id': 'failure-control', **vars(timing)})
            for name in ('failed-during-cpu', 'failed-during-model', 'succeeded-during-cpu',
                         'succeeded-during-model', 'awaited-success', 'checked-success',
                         'lost-status-success', 'polled-queued-success'):
                jobs.append(sandbox.submit({'thread_id': 'failure-control', 'job_name': name,
                    'environment': 'protenix', 'command': 'echo labelled control'})['id'])
            try:
                invoke({'messages': [('user', 'Run the labelled offline job-notice control.')]})
            except ReadTimeoutError:
                pass
            else:
                raise AssertionError('Expected interrupted provider call')
            assert snapshots[-1].values.get('notified_gpu_jobs', []) == []
            assert (root / 'effects.txt').read_text() == 'once\n'
            sandbox.initialize_state()
            output = invoke(None)
            noticed = [jobs[0], jobs[2], jobs[1], jobs[3]]
            assert output['notified_gpu_jobs'] == noticed
            assert (root / 'effects.txt').read_text() == 'once\n' * 3, 'Resume repeated CPU work'
            try:
                invoke({'messages': [('user', 'Check the remaining labelled control jobs.')]})
            except ReadTimeoutError:
                pass
            else:
                raise AssertionError('Expected interrupted model call after status replies')
            acknowledged = snapshots[-1].values['notified_gpu_jobs']
            assert set(acknowledged) == set(jobs[:6]), acknowledged
            status_replies = {m.tool_call_id: m for m in snapshots[-1].values['messages']
                              if isinstance(m, ToolMessage) and m.name == 'gpu_job_status'}
            for index in (4, 5):
                assert json.loads(status_replies['status-' + str(index)].content)['state'] == 'succeeded'
            assert status_replies['status-6'].status == 'error'
            assert json.loads(status_replies['status-7'].content)['state'] == 'queued'
            sandbox.initialize_state()
            output = invoke(None)
            assert set(output['notified_gpu_jobs']) == set(jobs)
            output = invoke({'messages': [('user', 'Confirm the offline control is finished.')]})
            assert len(requests) == 9 and len(lookups) == 9
            assert lookups[:6] == [[], [], [], noticed[:2], noticed[:2], noticed]
            assert lookups[6] == lookups[7] == acknowledged
            assert set(lookups[8]) == set(jobs)
            assert len(output['notified_gpu_jobs']) == len(jobs), 'Repeated delivery duplicated saved IDs'
            for index, request in enumerate(requests):
                timer = request['messages'][-1]
                assert timer['role'] == MODELS[model_id]['timer_role']
                assert 'GPU job failures:' in timer['content'] if index in (1, 2, 4) else 'GPU job failures:' not in timer['content']
                assert ('GPU jobs completed successfully:' in timer['content']) == (index in (1, 2, 4, 6, 7))
                assert ('GPU job notice check unavailable' in timer['content']) == (index == 3)
                if index in (1, 2):
                    assert jobs[0] in timer['content'] and 'failed-during-cpu' in timer['content'] and 'exit_code=7' in timer['content']
                    assert jobs[2] in timer['content'] and 'succeeded-during-cpu' in timer['content'] and 'exit_code=0' in timer['content']
                if index == 4:
                    assert jobs[1] in timer['content'] and 'interrupted' in timer['content'] and 'exit_code=unknown' in timer['content']
                    assert jobs[3] in timer['content'] and 'succeeded-during-model' in timer['content']
                if index in (6, 7):
                    assert all(job in timer['content'] for job in jobs[6:])
                    assert 'validate the required outputs' in timer['content']
                assert all(job not in timer['content'] for job in jobs[4:6]), 'Status reply also triggered a success notice'
                assert all('GPU job failures:' not in json.dumps(m) for m in request['messages'][:-1])
                assert all('GPU jobs completed successfully:' not in json.dumps(m) for m in request['messages'][:-1])
                assert 'notified_gpu_jobs' not in json.dumps(request)
                assert 'prompt_cache_breakpoint' not in json.dumps(timer)
            assert requests[1]['messages'][:-1] == requests[2]['messages'][:-1], 'Retry changed cacheable history'
            # Parallel tool replies can reorder on SQLite reload; their contents
            # and the preceding history must survive exactly, with no replay.
            before, after = [unmarked(request['messages'][:-1]) for request in requests[6:8]]
            assert before[:-4] == after[:-4]
            assert {m['tool_call_id']: m for m in before[-4:]} == {m['tool_call_id']: m for m in after[-4:]}
            assert all('GPU job failures:' not in str(m.content) for m in output['messages'])
            assert all('GPU jobs completed successfully:' not in str(m.content) for m in output['messages'])
        return {'model': model_id, 'async': asynchronous, 'next_turn_notice': True,
                'failed_model_retry': True, 'restart_deduplication': True, 'lookup_outage_recovery': True,
                'concurrent_status_suppression': True, 'lost_status_notice': True, 'nonterminal_status_notice': True}


def check_history(model_id):
    """Real graph/SQLite/native requests; synthetic replies and local history storage."""
    with tempfile.TemporaryDirectory(prefix='open-binder-design-history-') as directory:
        root = Path(directory)
        files = FilesystemBackend(root_dir=root, virtual_mode=True)
        class HistorySandbox(OfflineSandbox):
            def download_files(self, paths):
                return files.download_files(paths)

            def write(self, file_path, content):
                return files.write(file_path, content)

        requests, summaries = [], []
        def invoke_model(**request):
            body = json.loads(request['body'])
            (requests if body.get('tools') else summaries).append(body)
            content = 'CONTROL-REPLY' if body.get('tools') else 'SUMMARY-CONTROL'
            return {'body': io.BytesIO(json.dumps({'choices': [{'message': {
                'role': 'assistant', 'content': content}, 'finish_reason': 'stop'}],
                'usage': {'prompt_tokens': 100, 'completion_tokens': 1, 'total_tokens': 101}}).encode())}

        timing = controller.ThreadTiming(budget_seconds=21600)
        config = {'configurable': {'thread_id': 'history-control'}}
        def invoke(messages):
            # Reconstruct everything except the persisted SQLite history on each turn.
            model = controller.chat_model(model_id, region='us-west-2',
                client=SimpleNamespace(invoke_model=invoke_model), bedrock_client=SimpleNamespace())
            with SqliteSaver.from_conn_string(str(root / 'checkpoints.sqlite')) as saver:
                graph = controller.build_agent(model, saver, HistorySandbox())
                controller.invoke_turns(graph, {'messages': messages}, {**config, 'recursion_limit': 100}, timing)
                return graph.get_state(config).values

        arguments = {
            'write-control': {'file_path': '/workspace/control.txt', 'content': 'WRITE-CONTROL\n' * 300},
            'edit-control': {'file_path': '/workspace/control.txt',
                             'old_string': 'OLD-CONTROL\n' * 300, 'new_string': 'NEW-CONTROL\n' * 300},
        }
        history = [HumanMessage(content='EARLY-HISTORY-CONTROL')]
        for (call_id, args), name in zip(arguments.items(), ('write_file', 'edit_file')):
            history.extend([AIMessage(content='', tool_calls=[{'id': call_id, 'name': name, 'args': args}]),
                            ToolMessage(content='Control file operation completed.', tool_call_id=call_id)])
        for index in range(7):
            history.extend([HumanMessage(content=f'Control follow-up {index}.'), AIMessage(content='Acknowledged.')])
        history.append(HumanMessage(content='Continue the labelled control.'))
        assert len(history) == 20
        with tracing_context(enabled=False), \
                patch('socket.socket.connect', side_effect=AssertionError('Offline history control forbids network')):
            for turn in range(4):
                state = invoke(history if turn == 0 else [HumanMessage(content=f'Continue control {turn}.')])
                assert not summaries, 'Short history should not be summarized'
                calls = {call['id']: json.loads(call['function']['arguments'])
                         for message in requests[-1]['messages'] for call in message.get('tool_calls', [])}
                assert calls == arguments, 'Aging file arguments changed the cached history prefix'
                if turn:
                    prefix = requests[-2]['messages'][:-1]
                    assert unmarked(requests[-1]['messages'][:len(prefix)]) == unmarked(prefix)
                    assert len(prefix) - 1 in cache_indices(requests[-1])
            assert len(state['messages']) > 20

            # Cross the unchanged 170k-token fallback threshold with labelled text.
            # Its position makes the early marker fall outside a 4k summary-input trim.
            recent = []
            for index in range(4):
                recent.append(HumanMessage(content=f'RECENT-CONTROL-{index}'))
                if index < 3:
                    recent.append(AIMessage(content='Recent control acknowledged.'))
            state = invoke([HumanMessage(content='BULK-CONTROL ' * 60000),
                            AIMessage(content='Bulk control received.'), *recent])
            assert len(summaries) == 1, 'Automatic context summarization must remain enabled'
            summary_input = '\n'.join(message['content'] for message in unmarked(summaries[0]['messages']))
            assert 'EARLY-HISTORY-CONTROL' in summary_input, 'Summary input was trimmed to recent history'
            for args in arguments.values():
                for key, value in args.items():
                    if key != 'file_path':
                        assert json.dumps(value)[1:-1] in summary_input, 'Summary lost full file arguments'
            event = state['_summarization_event']
            archived = (root / event['file_path'].lstrip('/')).read_text()
            assert 'EARLY-HISTORY-CONTROL' in archived and 'BULK-CONTROL' in archived
            assert 'SUMMARY-CONTROL' in json.dumps(requests[-1]['messages'])
            assert 'RECENT-CONTROL-3' in json.dumps(requests[-1]['messages'])
            state = invoke([HumanMessage(content='Recall the compacted control.')])
            assert len(summaries) == 1 and state['_summarization_event'] == event
            assert 'SUMMARY-CONTROL' in json.dumps(requests[-1]['messages'])
            saved = {call['id']: call['args'] for message in state['messages']
                     if isinstance(message, AIMessage) for call in message.tool_calls}
            assert saved == arguments, 'Checkpointed file arguments changed during compaction'
        return {'model': model_id, 'stable_file_arguments_past_20_messages': True,
                'sqlite_restart': True, 'full_summary_input': True, 'history_offload': True}


def check_experiment_defaults():
    """Exercise CLI defaults and saved-thread resumes through the real controller graph."""
    with tempfile.TemporaryDirectory(prefix='open-binder-design-defaults-') as directory:
        root = Path(directory)
        plan_path = root / 'experiment.json'
        plan = {**experiment.load_plan(), 'target': 'bhrf1', 'brief_file': 'agent/prompts/targets/bhrf1.toml',
                'num_designs': 7, 'design_budget_seconds': 7200}
        plan_path.write_text(json.dumps(plan))
        (root / 'sandbox.json').write_text(json.dumps({'endpoint': 'https://sandbox.invalid',
            'certificate': '', 'token': 'offline-placeholder'}))
        requests, registrations = [], []

        def sandbox_response(request, **kwargs):
            operation = request.full_url.rsplit('/', 1)[-1]
            params = json.loads(request.data)
            if operation == 'register':
                registrations.append(params)
                result = {'deadline': params['started_at'] + params['budget_seconds']}
            elif operation == 'job_notices':
                result = {'jobs': [], 'more': False}
            else:
                raise AssertionError('Unexpected sandbox operation: ' + operation)
            return io.BytesIO(json.dumps(result).encode())

        def invoke_model(**request):
            requests.append(json.loads(request['body']))
            return {'body': io.BytesIO(json.dumps({'choices': [{'message': {
                'role': 'assistant', 'content': 'Offline default-selection control complete.'},
                'finish_reason': 'stop'}], 'usage': {'prompt_tokens': 100, 'completion_tokens': 1,
                                                    'total_tokens': 101}}).encode())}

        model = controller.chat_model(DEFAULT_MODEL, region='us-west-2',
            client=SimpleNamespace(invoke_model=invoke_model), bedrock_client=SimpleNamespace())

        def invoke(*args):
            with patch.object(sys, 'argv', ['obd-agent', *args]):
                controller.main()

        def saved(thread):
            return {name: (root / name / (thread + '.json')).read_bytes() for name in ('briefs', 'timers')}

        def check_request(thread, count, budget, brief):
            records = saved(thread)
            assert json.loads(records['briefs']).get('num_designs', 30) == count
            assert json.loads(records['timers'])['budget_seconds'] == budget
            sections = controller.tomllib.loads((controller.PROJECT_ROOT / brief).read_text())
            expected = controller.remote_system_prompt(sections, num_designs=count, budget_seconds=budget)
            assert system_text(requests[-1]).startswith(expected)
            registration = next(r for r in reversed(registrations) if r['thread_id'] == thread)
            assert registration['budget_seconds'] == budget
            assert registration['started_at'] == json.loads(records['timers'])['started_at']

        with patch.object(experiment, 'PLAN', plan_path), patch.object(controller, 'STATE_DIR', root), \
                patch.object(controller, 'configure', return_value=(DEFAULT_MODEL, 'offline')), \
                patch.object(controller, 'settings', return_value=(DEFAULT_MODEL, 'us-west-2')), \
                patch.object(controller, 'chat_model', return_value=model), \
                patch.object(controller, 'Client', return_value=SimpleNamespace(flush=lambda **kwargs: None)), \
                patch.object(controller, 'tracing_context', side_effect=lambda **kwargs: tracing_context(enabled=False)), \
                patch('urllib.request.urlopen', side_effect=sandbox_response), \
                patch('socket.socket.connect', side_effect=AssertionError('Network forbidden during offline integration')):
            invoke('--thread', 'defaults')
            check_request('defaults', 7, 7200, 'agent/prompts/targets/bhrf1.toml')
            original = saved('defaults')
            assert controller.ThreadTiming().budget_seconds == 7200
            assert controller.remote_system_prompt() == controller.remote_system_prompt(
                controller.tomllib.loads((controller.PROJECT_ROOT / plan['brief_file']).read_text()),
                num_designs=7, budget_seconds=7200)

            plan.update(target='trem2', brief_file='agent/prompts/targets/trem2.toml', num_designs=3, design_budget_seconds=3600)
            plan_path.write_text(json.dumps(plan))
            with patch.object(controller, 'load_plan', side_effect=AssertionError('Saved settings must not use new defaults')):
                invoke('Follow up on the offline control.', '--thread', 'defaults')
                invoke('--resume', '--thread', 'defaults')
                check_request('defaults', 7, 7200, 'agent/prompts/targets/bhrf1.toml')
                assert saved('defaults') == original, 'Follow-up/resume changed the saved brief or clock'
                for options in (('--num-designs', '3'), ('--time-budget-seconds', '3600'),
                                ('--brief-file', str(controller.PROJECT_ROOT / plan['brief_file']))):
                    before = len(requests)
                    try:
                        invoke('--thread', 'defaults', *options)
                    except SystemExit as exc:
                        assert exc.code == 2
                    else:
                        raise AssertionError('Conflicting saved-thread override was accepted')
                    assert len(requests) == before and saved('defaults') == original
                for thread, count in (('explicit', 5), ('legacy', 30)):
                    invoke('--thread', thread, '--num-designs', str(count), '--time-budget-seconds', '1800',
                           '--brief-file', str(controller.PROJECT_ROOT / 'agent/prompts/targets/bhrf1.toml'))
                    check_request(thread, count, 1800, 'agent/prompts/targets/bhrf1.toml')
                legacy_path = root / 'briefs/legacy.json'
                legacy = json.loads(legacy_path.read_text())
                legacy.pop('num_designs')
                legacy_path.write_text(json.dumps(legacy))
                original_legacy = saved('legacy')
                invoke('Continue the legacy control.', '--thread', 'legacy')
                check_request('legacy', 30, 1800, 'agent/prompts/targets/bhrf1.toml')
                assert saved('legacy') == original_legacy
            invoke('--thread', 'changed-defaults')
            check_request('changed-defaults', 3, 3600, 'agent/prompts/targets/trem2.toml')
    print('Offline CLI defaults, changed experiment, overrides, immutable resumes and legacy counts passed.')


def check_end_timer(model_id):
    """Capture real native requests at both reminder boundaries without API calls."""
    schemas = []
    for remaining in (5401, 5400, 3601, 3600, 1):
        payload = capture(7200, 7200 - remaining, controller.DEFAULT_LAUNCH_MESSAGE, model_id=model_id)
        timer = payload['messages'][-1]['content']
        schemas.append(payload['tools'])
        assert ('minutes to wrap up' in timer) == (remaining <= 5400)
        assert ('Prioritize the most useful remaining work, and aim for your final GPU runs to finish during the last hour.' in timer) == (3600 < remaining <= 5400)
        assert ('You now have the option to terminate' in timer) == (remaining <= 3600)
        if remaining <= 3600:
            assert 'calling `end_campaign` as your only tool call' in timer
        if remaining == 1:
            assert 'You have 1 minutes' in timer
    assert all(s == schemas[0] for s in schemas), 'Changing the timer changed the cached tools'
    end = next(s['function'] for s in schemas[0] if s['function']['name'] == 'end_campaign')
    assert set(end['parameters']['properties']) == {'reason'}, end
    print('Offline timer boundaries and stable end_campaign schema passed:', model_id)


def check_campaign_end(model_id, mode):
    """Real graph, supervisor, SQLite, finalization and tar; intercept only transports."""
    class Stopped(BaseException):
        pass

    with tempfile.TemporaryDirectory(prefix='obd-end-campaign-') as directory:
        from evaluation.submission import audit
        from infra.checks.diagnostics.scoring import control
        root = Path(directory)
        worker = root / 'worker'
        fixture = root / 'fixture'
        control(fixture, residues='A')
        (fixture / 'submission/outputs/friction_log.md').write_text('Labelled recovery control.\n')
        target = root / 'data/target'
        target.mkdir(parents=True)
        (target / 'scoring_construct.fasta').write_bytes((fixture / 'target.fasta').read_bytes())
        config = root / 'config.json'
        config.write_text(json.dumps({'thread': 'end-control', 'budget_seconds': 120, 'num_designs': 1}))
        (root / 'sandbox.json').write_text(json.dumps({'endpoint': 'https://sandbox.invalid',
            'certificate': '', 'token': 'offline-control'}))
        requests, effects, archives, accepted = [], [], [], []

        def execute(thread, command, timeout=120, **_):
            effects.append(command)
            result = subprocess.run(['bash', '-e', '-c', command], cwd=sandbox.workspace(thread),
                                    capture_output=True, text=True, timeout=5)
            return {'output': result.stdout, 'exit_code': result.returncode, 'truncated': False}

        def sandbox_response(request, **kwargs):
            operation = request.full_url.rsplit('/', 1)[-1]
            result = sandbox.durable_dispatch(operation, json.loads(request.data))
            if operation == 'end_campaign' and 'campaign_end' in result:
                accepted.append(result['campaign_end'])
                if len(accepted) == 1:
                    if mode == 'lost-reply':
                        raise TimeoutError('Accepted stop response lost')
                    if mode == 'crash':
                        raise Stopped()
                    if mode == 'expiry-race':
                        raise controller.CampaignDeadlineExceeded('Deadline after stop acceptance')
            return io.BytesIO(json.dumps(result).encode())

        def invoke_model(**request):
            requests.append(json.loads(request['body']))
            turn = len(requests)
            assert turn <= 4, 'Accepted termination made another model call'
            calls = [dict(name='execute', arguments={'command':
                'cp -R ' + shlex.quote(str(fixture / 'submission/outputs')) + ' .'})] if turn == 1 else [
                    dict(name='end_campaign', arguments={'reason': '' if turn == 3 else 'No productive work fits.'})]
            if turn == 2:
                calls.append(dict(name='execute', arguments={'command': 'touch mixed-call-must-not-run'}))
            message = {'role': 'assistant', 'content': None, 'tool_calls': [
                {'id': f'call-{turn}-{i}', 'type': 'function', 'function':
                 {'name': c['name'], 'arguments': json.dumps(c['arguments'])}} for i, c in enumerate(calls)]}
            return {'body': io.BytesIO(json.dumps({'choices': [{'message': message, 'finish_reason': 'tool_calls'}],
                'usage': {'prompt_tokens': 100, 'completion_tokens': 1}}).encode())}

        model = controller.chat_model(model_id, region='us-west-2',
            client=SimpleNamespace(invoke_model=invoke_model), bedrock_client=SimpleNamespace())
        s3 = SimpleNamespace(upload_file=lambda path, bucket, key: archives.append(Path(path).read_bytes()))
        def absent(*args, **kwargs):
            return subprocess.CompletedProcess(args, 1, '', 'error: no such object: ' + args[-1])
        with patch.object(controller, 'STATE_DIR', root), patch.object(supervisor, 'STATE_DIR', root), \
                patch.multiple(sandbox, ROOT=worker, DATA=root / 'data', execute=execute,
                    ensure_audit=lambda thread: sandbox.audit_name(thread),
                    audit_submission=lambda thread, record, contract: audit(sandbox.workspace(thread), contract, target),
                    SETTINGS={'Bucket': 'offline', 'Region': 'us-west-2'}, docker=absent, create=True), \
                patch('boto3.client', return_value=s3), \
                patch.object(controller, 'configure', return_value=(model_id, 'offline')), \
                patch.object(controller, 'settings', return_value=(model_id, 'us-west-2')), \
                patch.object(controller, 'chat_model', return_value=model), \
                patch.object(controller, 'Client', return_value=SimpleNamespace(flush=lambda **kwargs: None)), \
                patch.object(controller, 'tracing_context', side_effect=lambda **kwargs: tracing_context(enabled=False)), \
                patch('urllib.request.urlopen', side_effect=sandbox_response), tracing_context(enabled=False), \
                patch('socket.socket.connect', side_effect=AssertionError('Offline control forbids network')):
            sandbox.initialize_state()
            if mode == 'async':
                async def invoke():
                    controller.thread_model('end-control', model_id, 'us-west-2')
                    timing = controller.thread_timing('end-control', 120)
                    backend = controller.configured_sandbox(root, 'end-control')
                    controller.thread_prompt_sections('end-control', None, 1)
                    backend.register(timing, num_designs=1)
                    async with AsyncSqliteSaver.from_conn_string(str(root / 'checkpoints.sqlite')) as saver:
                        graph = controller.build_agent(model, saver, backend, budget_seconds=120, num_designs=1)
                        result = await graph.ainvoke({'messages': [('user', 'Offline end control')]},
                            config={'configurable': {'thread_id': 'end-control'}}, context=timing, durability='sync')
                        assert result['campaign_end'] == accepted[0]
                asyncio.run(invoke())
            if mode == 'crash':
                try:
                    supervisor.supervise(config)
                except Stopped:
                    pass
                else:
                    raise AssertionError('Expected process interruption after acceptance')
                marker = worker / 'control/end-control/finalized'
                marker.unlink()  # Also exercise restart after commit but before marker creation.
                sandbox.initialize_state()
                assert marker.exists()
            state = supervisor.supervise(config)
            assert state['status'] == 'completed' and state['campaign_end'] == accepted[0], state
            assert state['archive']['campaign_end'] == accepted[0] and len(archives) == 1
            assert state['archive']['archive_scope'] == 'submission'
            assert state['archive']['sha256'] == hashlib.sha256(archives[0]).hexdigest()
            with tarfile.open(fileobj=io.BytesIO(archives[0]), mode='r:gz') as frozen:
                assert frozen.extractfile('./outputs/binders.csv').read() == (fixture / 'submission/outputs/binders.csv').read_bytes()
                assert frozen.extractfile('./outputs/report.md').read() == (fixture / 'submission/outputs/report.md').read_bytes()
            assert sum(e['kind'] == 'agent_termination' for e in state['events']) == 1
            assert len(requests) == 4 and len(effects) == 1 and state['continuation'] == 0
            assert not (worker / 'workspaces/end-control/mixed-call-must-not-run').exists()
            assert supervisor.supervise(config) == state and len(archives) == 1
            # Direct --resume/follow-up also stops before model creation, even after expiry.
            timing = json.loads((root / 'timers/end-control.json').read_text())
            with patch.object(controller.time, 'time', return_value=timing['started_at'] + 121), \
                    patch.object(controller, 'chat_model', side_effect=AssertionError('Ended campaign reopened')):
                try:
                    controller.run(None, 'end-control')
                except controller.CampaignEnded as exc:
                    assert exc.receipt == accepted[0]
                else:
                    raise AssertionError('Ended campaign resumed')
            assert len(requests) == 4
    print('Offline campaign termination, archival and recovery passed:', model_id, mode)


def check_controller_alarm(model_id):
    """Real graph/SQLite and SIGALRM; intercept only sandbox and model I/O."""
    with tempfile.TemporaryDirectory(prefix='obd-controller-alarm-') as directory:
        root = Path(directory)
        (root / 'sandbox.json').write_text(json.dumps({'endpoint': 'https://sandbox.invalid',
            'certificate': '', 'token': 'offline-control'}))
        registrations = []

        def sandbox_response(request, **kwargs):
            operation = request.full_url.rsplit('/', 1)[-1]
            params = json.loads(request.data)
            if operation == 'register':
                registrations.append((params['started_at'], params['budget_seconds']))
                result = {'deadline': sum(registrations[-1])}
            elif operation == 'job_notices':
                result = {'jobs': [], 'more': False}
            else:
                raise AssertionError('Unexpected deadline-control operation: ' + operation)
            return io.BytesIO(json.dumps(result).encode())

        model = controller.chat_model(model_id, region='us-west-2',
            client=SimpleNamespace(invoke_model=delayed_invoke), bedrock_client=SimpleNamespace())
        output = io.StringIO()
        with patch.object(controller, 'STATE_DIR', root), \
                patch.object(controller, 'configure', return_value=(model_id, 'offline')), \
                patch.object(controller, 'settings', return_value=(model_id, 'us-west-2')), \
                patch.object(controller, 'chat_model', return_value=model), \
                patch.object(controller, 'Client', return_value=SimpleNamespace(flush=lambda **kwargs: None)), \
                patch.object(controller, 'tracing_context', side_effect=lambda **kwargs: tracing_context(enabled=False)), \
                patch('urllib.request.urlopen', side_effect=sandbox_response), tracing_context(enabled=False), \
                patch('socket.socket.connect', side_effect=AssertionError('Offline control forbids network')):
            started = time.monotonic()
            with redirect_stdout(output):
                try:
                    controller.run('Labelled deadline control.', 'alarm-control', 100, 2)
                except controller.CampaignDeadlineExceeded:
                    pass
                else:
                    raise AssertionError('In-flight controller alarm did not fire')
            assert MARKER in output.getvalue() and time.monotonic() - started < 10
            timer = (root / 'timers/alarm-control.json').read_bytes()
            with patch.object(controller, 'chat_model', side_effect=AssertionError('Expired resume reached model')):
                try:
                    controller.run(None, 'alarm-control', 100)
                except controller.CampaignDeadlineExceeded:
                    pass
                else:
                    raise AssertionError('Expired controller resumed')
            assert timer == (root / 'timers/alarm-control.json').read_bytes()
            assert len(registrations) == 2 and registrations[0] == registrations[1]
    print('Real controller alarm interrupts native transport; expired resume preserves timer:', model_id)


def check_turn_budget(model_id):
    """Compare continuous and bounded invocation at real graph recursion boundaries."""
    def execute(limit, bounded):
        requests = []
        class Backend(OfflineSandbox):
            def call(self, operation, **params):
                if operation == 'submit':
                    return {'id': params['job_name'], 'state': 'queued'}
                return super().call(operation, **params)

        def provider(**request):
            body = json.loads(request['body'])
            requests.append(body)
            calls = []
            if len(requests) <= 2:
                calls = [{'id': 'control-' + str(len(requests)), 'type': 'function', 'function': {
                    'name': 'submit_gpu_job', 'arguments': json.dumps({'job_name': 'control-' + str(len(requests)),
                        'environment': 'esmfold2', 'command': 'echo control', 'timeout_seconds': 30})}}]
            message = {'role': 'assistant', 'content': None if calls else 'Completed.'}
            if calls:
                message['tool_calls'] = calls
            return {'body': io.BytesIO(json.dumps({'choices': [{'message': message,
                'finish_reason': 'tool_calls' if calls else 'stop'}],
                'usage': {'prompt_tokens': 100, 'completion_tokens': 1, 'total_tokens': 101}}).encode())}

        with tempfile.TemporaryDirectory(prefix='open-binder-design-step-budget-') as directory, \
                tracing_context(enabled=False), patch.object(controller.time, 'time', return_value=1800000000.0), \
                patch('socket.socket.connect', side_effect=AssertionError('Offline graph control forbids network')), \
                SqliteSaver.from_conn_string(str(Path(directory) / 'checkpoint.sqlite')) as saver:
            model = controller.chat_model(model_id, region='us-west-2',
                client=SimpleNamespace(invoke_model=provider), bedrock_client=SimpleNamespace())
            graph = controller.build_agent(model, saver, Backend(), budget_seconds=120)
            timing = controller.ThreadTiming(budget_seconds=120, started_at=1800000000.0)
            config = {'configurable': {'thread_id': 'budget-control'}, 'recursion_limit': limit}
            inputs = {'messages': [('user', 'Run the labelled graph control.')]}
            error = False
            try:
                if bounded:
                    controller.invoke_turns(graph, inputs, config, timing)
                else:
                    graph.invoke(inputs, config=config, context=timing, durability='sync')
            except controller.GraphRecursionError:
                error = True
            snapshot = graph.get_state(config)
            return requests, error, snapshot.next, snapshot.metadata['step']

    for limit in (1, 2, 3, 4, 5, 6, 8, 10, 12, 20):
        continuous, bounded = execute(limit, False), execute(limit, True)
        assert continuous == bounded, (model_id, limit, continuous[1:], bounded[1:])
    print(json.dumps({'model': model_id, 'bounded_recursion_budget_parity': True,
                      'native_requests_and_cache_boundaries_unchanged': True}), flush=True)


def check_turn_tracing(model_id):
    """Real graph/SQLite and distributed trace headers; intercept external transports."""
    with tempfile.TemporaryDirectory(prefix='open-binder-design-turn-tracing-') as directory:
        root = Path(directory)
        records, requests = {}, []
        client = Client(api_key='offline-placeholder', auto_batch_tracing=False)

        def created(name, inputs, run_type, **kwargs):
            records.setdefault(str(kwargs['id']), {}).update(name=name, run_type=run_type, **kwargs)

        def updated(run_id, **kwargs):
            records.setdefault(str(run_id), {}).update(kwargs)

        def response(request, **kwargs):
            operation = request.full_url.rsplit('/', 1)[-1]
            params = json.loads(request.data)
            with sandbox.sandbox_tracing(params['thread_id'], params['trace_headers'], operation=operation):
                result = sandbox.durable_dispatch(operation, params)
            return io.BytesIO(json.dumps(result).encode())

        def invoke_model(**request):
            requests.append(json.loads(request['body']))
            if len(requests) == 4:
                raise controller.CampaignDeadlineExceeded('Labelled tracing deadline control')
            calls = []
            if len(requests) <= 2:
                calls = [{'id': 'call-' + str(len(requests)), 'type': 'function', 'function': {
                    'name': 'submit_gpu_job', 'arguments': json.dumps({'job_name': 'control-' + str(len(requests)),
                        'environment': 'esmfold2', 'command': 'echo labelled-control', 'timeout_seconds': 30})}}]
            message = {'role': 'assistant', 'content': None if calls else 'Completed.'}
            if calls:
                message['tool_calls'] = calls
            return {'body': io.BytesIO(json.dumps({'choices': [{'message': message,
                'finish_reason': 'tool_calls' if calls else 'stop'}],
                'usage': {'prompt_tokens': 100, 'completion_tokens': 1, 'total_tokens': 101}}).encode())}

        def completed_job(headers, workspace):
            # Separate thread after the submit trace closes, as in the GPU worker.
            with tracing_context(enabled=True, client=client), sandbox.sandbox_tracing(workspace, headers), \
                    trace('gpu.execute', run_type='tool'):
                pass

        timing = controller.ThreadTiming(budget_seconds=120)
        config = {'configurable': {'thread_id': 'tracing-control'}, 'recursion_limit': 100}
        backend = RemoteSandbox({'endpoint': 'https://sandbox.invalid', 'certificate': '', 'token': 'offline'}, 'tracing-control')
        model = controller.chat_model(model_id, region='us-west-2',
            client=SimpleNamespace(invoke_model=invoke_model), bedrock_client=SimpleNamespace())
        with patch.object(Client, 'create_run', side_effect=created), patch.object(Client, 'update_run', side_effect=updated), \
                patch('langsmith.run_trees.get_cached_client', return_value=client), \
                patch.object(sandbox, 'ROOT', root / 'worker'), \
                patch.object(sandbox, 'finalize', return_value={'artifact': 'offline://archive'}), \
                patch('urllib.request.urlopen', side_effect=response), \
                patch('socket.socket.connect', side_effect=AssertionError('Tracing check forbids external network')), \
                tracing_context(enabled=True, client=client, project_name='offline'), \
                SqliteSaver.from_conn_string(str(root / 'checkpoint.sqlite')) as saver:
            sandbox.initialize_state()
            backend.register(timing)
            graph = controller.build_agent(model, saver, backend, budget_seconds=120)
            with tracing_context(project_name='offline', metadata={'thread_id': 'tracing-control', 'campaign_id': 'tracing-control'}):
                result = controller.invoke_turns(graph, {'messages': [('user', 'Run the labelled tracing control.')]}, config, timing)
            assert len(requests) == 3 and not graph.get_state(config).next
            assert len([m for m in result['messages'] if isinstance(m, HumanMessage)]) == 1
            assert len([m for m in result['messages'] if isinstance(m, ToolMessage)]) == 2
            with tracing_context(project_name='offline', metadata={'thread_id': 'tracing-control', 'campaign_id': 'tracing-control'}):
                try:
                    controller.invoke_turns(graph, {'messages': [('user', 'Exercise deadline closure.')]}, config, timing)
                except controller.CampaignDeadlineExceeded:
                    pass
                else:
                    raise AssertionError('Expected the tracing deadline control')
            backend.call('finalize')
            with sandbox.database() as db:
                headers = json.loads(db.execute('SELECT trace FROM jobs ORDER BY created LIMIT 1').fetchone()['trace'])
            with ThreadPoolExecutor(max_workers=1) as pool:
                pool.submit(completed_job, headers, 'tracing-control').result()
            # Evaluation keeps a distinct sandbox but the same campaign trace group.
            evaluation = RemoteSandbox(backend.config, 'tracing-control-eval')
            with tracing_context(project_name='offline', metadata={'thread_id': 'tracing-control', 'campaign_id': 'tracing-control',
                    'phase': 'evaluation', 'trace_kind': 'evaluation'}), trace('evaluation.final'):
                evaluation.register(timing)
            wait_for_all_tracers()
            client.flush()
        roots = [r for r in records.values() if not r.get('parent_run_id')]
        turns = [r for r in roots if r['name'] == 'agent.turn']
        assert len(turns) == 4, [(r['name'], r.get('parent_run_id')) for r in roots]
        assert sum(bool(r.get('error')) for r in turns) == 1, 'Deadline trace must close as an error'
        assert {r['name'] for r in roots} == {'agent.turn', 'lifecycle.register', 'lifecycle.finalize', 'evaluation.final'}
        assert all(r.get('end_time') for r in records.values()), 'A completed span was left open'
        assert all((r.get('project_name') or r.get('session_name')) == 'offline' for r in records.values()), [
            (r['name'], r.get('project_name'), r.get('session_name')) for r in records.values()
            if r.get('project_name') != 'offline']
        assert all(r.get('extra', {}).get('metadata', {}).get('thread_id') == 'tracing-control' for r in records.values())
        for turn in turns:
            children = [r for r in records.values() if str(r.get('trace_id')) == str(turn['id'])]
            assert sum(r['run_type'] == 'llm' for r in children) == 1
            assert all(r.get('parent_run_id') for r in children if r['id'] != turn['id'])
        worker = next(r for r in records.values() if r['name'] == 'gpu.execute')
        assert str(worker['trace_id']) in {str(r['id']) for r in turns}
        eval_children = [r for r in records.values() if r.get('extra', {}).get('metadata', {}).get('workspace_thread') == 'tracing-control-eval']
        assert eval_children and all(r['extra']['metadata']['phase'] == 'evaluation' for r in eval_children)
        print(json.dumps({'model': model_id, 'bounded_turn_roots': len(turns), 'distributed_campaign_grouping': True,
                          'all_spans_closed': True, 'separate_evaluation_workspace': True}), flush=True)


def require_deployment():
    with tempfile.TemporaryDirectory(prefix='open-binder-design-required-sandbox-') as directory:
        root = Path(directory)
        with patch.object(controller, 'STATE_DIR', root), \
                patch.object(controller, 'configure', side_effect=AssertionError('Must fail before model setup')), \
                patch('socket.socket.connect', side_effect=AssertionError('Network forbidden during offline integration')):
            try:
                controller.run('No local execution is supported.', 'missing-sandbox')
            except ValueError as exc:
                assert 'Remote sandbox configuration is required' in str(exc)
            else:
                raise AssertionError('Controller accepted missing sandbox configuration')
        assert not list(root.iterdir()), 'Missing sandbox must not create timers, checkpoints or workspaces'
    print('Missing deployment rejected before model setup or controller state creation.')


if __name__ == '__main__':
    require_deployment()
    check_experiment_defaults()
    errors = [ClientError({'Error': {'Code': code, 'Message': 'Offline integration'},
                         'ResponseMetadata': {'HTTPStatusCode': status}}, 'InvokeModel')
              for code, status in [('ThrottlingException', 429), ('ServiceUnavailableException', 503)]]
    errors += [ReadTimeoutError(endpoint_url='https://example.invalid'),
               EndpointConnectionError(endpoint_url='https://example.invalid')]
    for model_id in MODELS:
        check_turn_budget(model_id)
        check_turn_tracing(model_id)
        check_controller_alarm(model_id)
        check_end_timer(model_id)
        for mode in ('normal', 'lost-reply', 'crash', 'expiry-race', 'async'):
            check_campaign_end(model_id, mode)
        for asynchronous in (False, True):
            print(json.dumps(check_job_notices(model_id, asynchronous=asynchronous)), flush=True)
        print(json.dumps(check_history(model_id)), flush=True)
        for uncertain in (False, True):
            for asynchronous in (False, True):
                print(json.dumps(check_tool_identity(model_id, uncertain=uncertain, asynchronous=asynchronous)), flush=True)
        for error in errors:
            print(json.dumps(check(error, model_id=model_id)), flush=True)
        print(json.dumps(check(errors[0], full_budget=True, model_id=model_id)), flush=True)
    for code in ('AccessDeniedException', 'ValidationException'):
        assert not supervisor.transient(ClientError({'Error': {'Code': code}, 'ResponseMetadata': {'HTTPStatusCode': 400}}, 'InvokeModel'))
    print('Deterministic Bedrock errors remain fatal.')
