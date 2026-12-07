"""Controller prefix-caching integration. --live makes bounded model calls."""
import argparse
import copy
import json
import signal
import time
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

import boto3
from botocore.config import Config
from langchain_core.callbacks import BaseCallbackHandler
from langchain_core.messages import AIMessage, HumanMessage, SystemMessage, ToolMessage
from langgraph.checkpoint.sqlite import SqliteSaver
from langsmith import Client, trace, tracing_context

from agent import controller
from infra.checks.diagnostics.model_input import capture, system_text
from agent.models import MODELS, DEFAULT_MODEL
from infra.checks.diagnostics.model_input import Captured, OfflineSandbox


def cache_indices(request):
    return [i for i, message in enumerate(request['messages'])
            if isinstance(message.get('content'), list)
            and any('prompt_cache_breakpoint' in block for block in message['content'])]


def unmarked(messages):
    messages = copy.deepcopy(messages)
    for message in messages:
        if isinstance(message.get('content'), list):
            for block in message['content']:
                block.pop('prompt_cache_breakpoint', None)
            if len(message['content']) == 1 and message['content'][0]['type'] == 'text':
                message['content'] = message['content'][0]['text']
    return messages


def verified_trace(client, root_id, expected_calls):
    """Wait for this control's flushed spans to become query-visible."""
    def descendants(run):
        return [run] + [r for child in run.child_runs or [] for r in descendants(child)]
    for attempt in range(10):
        try:
            saved = client.read_run(root_id, load_child_runs=True)
        except KeyError:
            # Pinned LangSmith can see a child before its intermediate parent
            # during ingestion and fail while assembling the returned tree.
            time.sleep(2)
            continue
        spans = descendants(saved)
        if sum(r.run_type == 'llm' for r in spans) == expected_calls and all(
                r.end_time and not r.error for r in spans):
            return saved
        time.sleep(2)
    raise AssertionError('LangSmith trace incomplete or contains errors')


def history_boundaries(model_id):
    """Intercept the native transport across tool batches, follow-ups and restart."""
    history = [SystemMessage(content='Synthetic cache control.'), HumanMessage(content='Read controls.')]
    exchanges = [
        [AIMessage(content='', tool_calls=[{'id': name, 'name': 'control', 'args': {}}
                                          for name in ('a', 'b')]),
         ToolMessage(content='CONTROL A', tool_call_id='a'),
         ToolMessage(content='CONTROL B', tool_call_id='b')],
        [AIMessage(content='Both controls read.'), HumanMessage(content='Read one more.')],
        [AIMessage(content='', additional_kwargs={'reasoning': 'Read the fresh control.'},
                   tool_calls=[{'id': 'c', 'name': 'control', 'args': {}}]),
         ToolMessage(content='CONTROL C', tool_call_id='c')],
        [],  # A retry/resume without new messages must preserve the same boundary.
    ]
    requests = []
    def intercept(**request):
        requests.append(json.loads(request['body']))
        raise Captured()
    for turn, exchange in enumerate([[], *exchanges]):
        history.extend(exchange)
        original = copy.deepcopy(history)
        system = history[0].model_copy(update={'content': [
            *history[0].content_blocks,
            {'type': 'text', 'text': f'<run_timer>\nTime remaining: {100-turn} seconds\n</run_timer>'}]})
        # Recreate the adapter, as happens when reopening a saved thread.
        model = controller.chat_model(model_id, region='us-west-2',
            client=SimpleNamespace(invoke_model=intercept), bedrock_client=SimpleNamespace())
        with tracing_context(enabled=False):
            try: model.invoke([system, *history[1:]])
            except Captured: pass
        assert history == original
        request = requests[-1]
        assert len(cache_indices(request)) <= 3
        assert len(request['messages']) - 1 not in cache_indices(request), 'Timer cannot be cached'
        if turn:
            previous = requests[-2]['messages'][:-1]
            assert unmarked(request['messages'][:len(previous)]) == unmarked(previous)
            assert len(previous) - 1 in cache_indices(request), 'Previous history boundary was lost'
            assert request['messages'][-1] != requests[-2]['messages'][-1]


def offline(model_id=DEFAULT_MODEL):
    timer_role = MODELS[model_id]['timer_role']
    with tracing_context(enabled=False):
        first=capture(21600,10,'Start the reviewed task.',num_designs=5,model_id=model_id)
        later=capture(21600,20,'Start the reviewed task.',num_designs=5,model_id=model_id)
    assert first['reasoning_effort']=='max' and first['max_tokens']==65536
    assert first['prompt_cache_options']=={'mode':'explicit','ttl':'30m'}
    assert first['messages'][:-1]==later['messages'][:-1]
    assert first['messages'][-1]!=later['messages'][-1]
    assert first['messages'][-1]['role'] == timer_role
    assert first['messages'][-1]['content'].splitlines() == [
        '<run_timer>', 'Time elapsed: 10 seconds', 'Time remaining: 21590 seconds', '</run_timer>']
    assert system_text(first) == system_text(later) and '<run_timer>\n' not in system_text(first)
    assert 'Clock updates are runtime metadata, not new user requests.' in system_text(first)
    assert first['tools']==later['tools']
    assert first['messages'][0]['content'][-1]['prompt_cache_breakpoint']=={'mode':'explicit'}
    assert not {'task', 'write_todos'} & {t['function']['name'] for t in first['tools']}
    # Exercise real native conversion after a tool, including malformed-call history.
    history = [SystemMessage(content=[{'type': 'text', 'text': 'Control instructions'},
                 {'type': 'text', 'text': '<run_timer>\nTime remaining: 10 seconds\n</run_timer>'}]),
               HumanMessage(content='Read the control.'),
               AIMessage(content='', additional_kwargs={'reasoning_content': 'Control reasoning',
                                                       'reasoning': 'Alternate control reasoning'},
                         tool_calls=[{'id': 'ok', 'name': 'control', 'args': {}}],
                         invalid_tool_calls=[{'id': 'bad', 'name': 'control', 'args': '{broken'}]),
               ToolMessage(content='CONTROL', tool_call_id='ok'),
               ToolMessage(content='Invalid arguments', tool_call_id='bad')]
    original = copy.deepcopy(history)
    requests = []
    def intercept(**request):
        requests.append(json.loads(request['body']))
        raise Captured()
    model = controller.chat_model(model_id, region='us-west-2',
        client=SimpleNamespace(invoke_model=intercept), bedrock_client=SimpleNamespace())
    with tracing_context(enabled=False):
        try: model.invoke(history)
        except Captured: pass
    assert history == original, 'Native cache markers/timers must not mutate checkpoints'
    assistant = requests[0]['messages'][2]
    assert assistant.get('reasoning_content') == 'Control reasoning'
    assert assistant.get('reasoning') == 'Alternate control reasoning'
    assert json.loads(assistant['tool_calls'][1]['function']['arguments']) == {'__invalid_tool_call_arguments': '{broken'}
    assert '<run_timer>' in requests[0]['messages'][-1]['content']
    assert requests[0]['messages'][-1]['role'] == timer_role
    history_boundaries(model_id)
    print(model_id + ': offline graph, tool history and request-only cache/timer checks passed.')


def live(model_id=DEFAULT_MODEL):
    """Live Bedrock, real Deep Agents/SQLite; synthetic sandbox status only."""
    timer_role = MODELS[model_id]['timer_role']
    _,project=controller.configure()
    plan = json.loads((controller.PROJECT_ROOT / 'config/experiment.json').read_text())
    account, region = plan['account'], plan['bedrock_region']
    session = boto3.Session()
    config = Config(connect_timeout=10, read_timeout=240, retries={'max_attempts': 0})
    identity = session.client('sts', region_name=region, config=config).get_caller_identity()
    assert identity['Account'] == account, 'Unexpected account; refusing model calls'
    runtime = session.client('bedrock-runtime', region_name=region, config=config)
    client=Client(tracing_sampling_rate=1.0)
    thread=model_id.removeprefix('us.').replace('.', '-')+'-cache-'+uuid4().hex[:10]
    folder = controller.STATE_DIR / 'checks' / thread
    folder.mkdir(parents=True)
    result = dict(thread=thread, model=model_id, region=region, account=account,
                  control=True, sandbox='synthetic status; no remote execution', calls=[],
                  requests=[], roots=[], registrations=[], receipts={}, passed=False)
    def capture_request(params, **_):
        result['requests'].append({'model': params['modelId'], **json.loads(params['body'])})
    runtime.meta.events.register('before-parameter-build.bedrock-runtime.InvokeModel', capture_request)
    returned_messages = []
    class Record(BaseCallbackHandler):
        def on_llm_end(self, response, *, run_id, **_):
            message = response.generations[0][0].message
            returned_messages.append(message.model_copy(deep=True))
            entry = dict(run_id=str(run_id), usage=message.usage_metadata,
                         text=message.text, tool_calls=message.tool_calls,
                         reasoning_fields=[key for key in ('reasoning', 'reasoning_content') if message.additional_kwargs.get(key)],
                         metadata=message.response_metadata)
            result['calls'].append(entry)
            print(json.dumps({'call': len(result['calls']), 'usage': entry['usage']}), flush=True)
            # A coincidentally identical rounded timer can hide cache invalidation.
            time.sleep(1.05)
    def new_model():
        return controller.chat_model(model_id, region=region, client=runtime, callbacks=[Record()])
    guidance = next(paragraph for paragraph in controller.SYSTEM_PROMPT.read_text().split('\n\n')
                    if paragraph.startswith('Clock updates are runtime metadata'))
    stable='Infrastructure control '+thread+'. No scientific experiment.\n'+guidance+'\n'+''.join(
        f'Reference entry {n}: stable synthetic context for verifying prompt cache reuse.\n' for n in range(200))
    def messages(i):
        return [SystemMessage(content=[{'type':'text','text':stable},{'type':'text',
            'text':f'<run_timer>\nTime remaining: {120-i} seconds\n</run_timer>'}]),HumanMessage(content='Reply READY.')]
    class StatusControl(OfflineSandbox):
        def call(self, operation, **params):
            if operation == 'job_notices':
                return super().call(operation, **params)
            if operation == 'register':
                result['registrations'].append(params)
                return {'deadline': params['started_at'] + params['budget_seconds']}
            assert operation == 'status', 'Only synthetic status is permitted: ' + operation
            assert params == {'job_id': expected_job, 'wait_seconds': 0}, params
            assert expected_job not in result['receipts'], 'Control tool was repeated'
            receipt = 'CONTROL-' + uuid4().hex
            result['receipts'][expected_job] = receipt
            return {'id': expected_job, 'state': 'succeeded', 'receipt': receipt, 'control': True,
                    'control_data': ''.join(f'{expected_job} reference {n}: synthetic status data.\n'
                                            for n in range(200))}
    # This large control budget avoids scientific wrap-up instructions. A separate
    # five-minute alarm bounds the entire check; there is no scientific clock/run.
    timing = controller.ThreadTiming(budget_seconds=21600)
    (folder / 'timer.json').write_text(json.dumps(vars(timing)))
    prompt = stable + ('\nThis is only a transport control. Use only gpu_job_status when requested. '
        'Call it once for the requested job_id and wait_seconds=0, then reply with only '
        'the receipt in its result. On a recall request, reply with only the previous '
        'receipt without tools. Never execute code, access files, submit jobs, or plan designs.')
    def deadline(*_): raise TimeoutError('Five-minute cache control deadline reached')
    previous = signal.signal(signal.SIGALRM, deadline)
    signal.setitimer(signal.ITIMER_REAL, 300)
    try:
        metadata = {'thread_id': thread, 'infrastructure_control': True, 'model_id': model_id,
                    'reasoning_effort': 'max', 'timer_started_at': timing.started_at,
                    'time_budget_seconds': timing.budget_seconds}
        with tracing_context(enabled=True,client=client,project_name=project,metadata=metadata,tags=['control','cache-verification']):
          with trace('cache-control', inputs={'model': model_id}, client=client, project_name=project) as root:
            result['roots'].append(str(root.id))
            model = new_model()
            for i in range(3):
                reply=model.invoke(messages(i))
                # Warm-up measures cache usage; the graph below checks actual
                # response correctness against unpredictable tool receipts.
                assert not reply.tool_calls
                assert reply.response_metadata['finish_reason'] == 'stop', 'Warm-up must finish normally'
                if i and reply.usage_metadata['input_token_details']['cache_read']>0: break
            assert result['calls'][0]['usage']['input_token_details']['cache_creation']>0
            assert result['calls'][-1]['usage']['input_token_details']['cache_read']>0
            assert result['calls'][-1]['usage']['input_token_details']['cache_read'] >= \
                result['calls'][-2]['usage']['input_tokens'] - 128, 'Changing timer invalidated the stable input'
            assert result['calls'][-1]['usage']['input_token_details']['cache_creation'] == 0, \
                'Changing timer rewrote the unchanged history prefix'
            warm_count = len(result['calls'])
            # Reopen SQLite and reconstruct model/graph on every follow-up.
            for round_number in range(1, 5):
                expected_job = f'control-{round_number}'
                message = (f'Call gpu_job_status for job_id={expected_job}, wait_seconds=0. Return only its receipt.'
                           if round_number <= 3 else 'Recall only the receipt from control-3. Do not call tools.')
                backend = StatusControl()
                backend.thread_id = thread
                timing = controller.ThreadTiming(**json.loads((folder / 'timer.json').read_text()))
                backend.register(timing)
                with SqliteSaver.from_conn_string(str(folder / 'checkpoints.sqlite')) as saver, \
                        patch.object(controller, 'remote_system_prompt', return_value=prompt):
                    graph = controller.build_agent(new_model(), saver, backend)
                    # before_agent, then before_model/model/tools and before_model/model:
                    # room for exactly one tool exchange per round.
                    cfg = {'configurable': {'thread_id': thread}, 'recursion_limit': 8}
                    output = graph.invoke({'messages': [HumanMessage(content=message)]},
                                          config=cfg, context=timing, durability='sync')
                    answer = output['messages'][-1].text.strip()
                    receipt = result['receipts'].get(expected_job if round_number <= 3 else 'control-3')
                    assert receipt and receipt in answer, 'Response must retain the fresh tool receipt'
                    assert all(other not in answer for other in result['receipts'].values() if other != receipt)
                    assert all('<run_timer>' not in str(m.content) for m in output['messages'])
                print('Controller round', round_number, 'passed with reopened SQLite.', flush=True)
            assert len(result['receipts']) == 3
            assert all(r == result['registrations'][0] for r in result['registrations'])
            graph_calls = result['calls'][warm_count:]
            assert len(graph_calls) == 7, 'Expected three tool exchanges and one recall'
            assert all(c['usage']['input_token_details']['cache_read'] > 0 for c in graph_calls[1:])
            graph_requests = result['requests'][warm_count:]
            # Match every returned reasoning field to the actual wire history,
            # including tool responses and SQLite/model reconstruction.
            for turn, request in enumerate(graph_requests):
                assistants = [m for m in request['messages'] if m['role'] == 'assistant']
                assert len(assistants) == turn, 'Assistant history was lost or duplicated'
                for returned, replayed in zip(returned_messages[warm_count:warm_count + turn], assistants):
                    for key in ('reasoning', 'reasoning_content'):
                        assert replayed.get(key) == returned.additional_kwargs.get(key), \
                            'Returned reasoning must be replayed unchanged: ' + key
            for before, after in zip(graph_requests, graph_requests[1:]):
                prefix = before['messages'][:-1]
                assert unmarked(after['messages'][:len(prefix)]) == unmarked(prefix)
                assert len(prefix) - 1 in cache_indices(after), 'Previous input must remain an explicit lookup'
                assert before['messages'][-1] != after['messages'][-1], 'Timer must change on every call'
            # The large tool results must themselves be reused, including after
            # SQLite/model reconstruction. A system-only hit cannot pass this.
            for before, after in zip(graph_calls, graph_calls[1:]):
                assert after['usage']['input_token_details']['cache_read'] >= before['usage']['input_tokens'] - 128, \
                    'Cache failed to reuse the previous history prefix'
            assert all(c['reasoning_fields'] for c in result['calls'] if c['usage']['output_token_details']['reasoning'] > 0)
            if MODELS[model_id]['replay_reasoning']:
                assert any(m.get('reasoning') or m.get('reasoning_content') for m in result['requests'][-1]['messages'])
            for request in result['requests']:
                assert request['model'] == model_id and request['reasoning_effort'] == 'max'
                assert request['prompt_cache_options'] == {'mode': 'explicit', 'ttl': '30m'}
                assert '<run_timer>' in request['messages'][-1]['content']
                assert request['messages'][-1]['role'] == timer_role
                assert guidance not in request['messages'][-1]['content']
                assert all('<run_timer>' not in json.dumps(m) for m in request['messages'][:-1])
            root.end(outputs={'passed': True, 'rounds': 4})
        client.flush(timeout=15)
        saved = verified_trace(client, result['roots'][0], len(result['calls']))
        result['trace_url'] = client.get_run_url(run=saved)
        result['trace_verified'] = True
        result['passed'] = True
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)
        client.flush(timeout=15)
        (folder / 'result.json').write_text(json.dumps(result, indent=2, default=str)+'\n')
        print('Live control evidence:',folder / 'result.json')
    print('Verified live controller rounds, cache reuse, and LangSmith trace:', result['trace_url'])


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--live',action='store_true')
    parser.add_argument('--model',choices=MODELS,default=DEFAULT_MODEL)
    args=parser.parse_args()
    offline(args.model)
    if args.live:live(args.model)
