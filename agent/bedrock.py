"""Reviewed controller models using native Bedrock requests and prefix caching."""
import copy
import json

from langchain_aws import ChatBedrockConverse
from langchain_core.messages import AIMessage, SystemMessage, convert_to_openai_messages
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.utils.function_calling import convert_to_openai_tool
from agent.models import validate_model


def native_message(message, replay_reasoning=False):
    """Encode history without checkpoint metadata; retain native model reasoning."""
    payload = convert_to_openai_messages(message, text_format='block')
    content = [block for block in payload['content']
               if block.get('type') not in {'thinking', 'reasoning', 'reasoning_content'}]
    if len(content) == 1 and content[0].get('type') == 'text':
        content = content[0]['text']
    payload['content'] = content or ''
    if isinstance(message, AIMessage):
        if replay_reasoning:
            for key in ('reasoning', 'reasoning_content'):
                if message.additional_kwargs.get(key):
                    payload[key] = message.additional_kwargs[key]
        # Retain malformed calls in history without sending invalid JSON arguments.
        for call in message.invalid_tool_calls:
            payload.setdefault('tool_calls', []).append({
                'id': call['id'], 'type': 'function', 'function': {
                    'name': call['name'], 'arguments': json.dumps({
                        '__invalid_tool_call_arguments': call['args']}, ensure_ascii=False)}})
        if payload.get('tool_calls') and not payload['content']:
            payload['content'] = None
    return payload


class ControllerBedrock(ChatBedrockConverse):
    disable_streaming: bool = True

    def bind_tools(self, tools, *, tool_choice=None, **kwargs):
        if tool_choice == 'any':
            tool_choice = 'required'
        elif isinstance(tool_choice,str) and tool_choice not in ('auto','none','required'):
            tool_choice = {'type':'function','function':{'name':tool_choice}}
        if tool_choice is not None:
            kwargs['tool_choice']=tool_choice
        return self.bind(tools=[convert_to_openai_tool(tool) for tool in tools],**kwargs)

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        policy = validate_model(self.model_id)
        # TimerMiddleware appends one request-only block to the system message.
        # Put it after all reusable history; never alter checkpoint messages.
        clean=[];timers=[]
        for message in messages:
            if isinstance(message,SystemMessage):
                stable=[]
                for block in message.content_blocks:
                    if block.get('type')=='text' and block.get('text','').startswith('<run_timer>\n'):
                        timers.append(block['text'])
                    else:stable.append(block)
                message=message.model_copy(update={'content':stable})
            clean.append(message)
        payload=copy.deepcopy([native_message(m, policy['replay_reasoning']) for m in clean])
        # Explicit caching only looks up marked prefixes. Retain the previous
        # input boundary (before the latest assistant reply) as history grows,
        # alongside the system fallback and the new history write boundary.
        # Derive it from history so reopening SQLite needs no model-local state.
        previous = next((i - 1 for i in range(len(payload) - 1, 0, -1)
                         if payload[i]['role'] == 'assistant'), 0)
        for index in dict.fromkeys([0, previous, len(payload)-1]):
            content=payload[index].get('content')
            if isinstance(content,str) and content:
                payload[index]['content']=[{'type':'text','text':content,
                    'prompt_cache_breakpoint':{'mode':'explicit'}}]
            elif isinstance(content,list):
                for block in reversed(content):
                    if block.get('type')=='text':
                        block['prompt_cache_breakpoint']={'mode':'explicit'}
                        break
        if timers:
            # GLM's hosted system-message handling invalidates history caching
            # even for a trailing timer. Kimi preserves the system-role suffix.
            payload.append({'role': policy['timer_role'], 'content': '\n'.join(timers)})
        body=dict(messages=payload,max_tokens=self.max_tokens,reasoning_effort='max',
                  prompt_cache_options={'mode':'explicit','ttl':'30m'})
        for name in ('tools','tool_choice','parallel_tool_calls'):
            if name in kwargs:body[name]=kwargs.pop(name)
        if stop:body['stop']=stop
        # Fail on unknown settings instead of silently dropping requested behavior.
        if kwargs:raise ValueError('Unsupported native Bedrock settings: '+', '.join(sorted(kwargs)))
        response=self.client.invoke_model(modelId=self.model_id,body=json.dumps(body),
                                          contentType='application/json',accept='application/json')
        with response['body'] as stream:result=json.loads(stream.read())
        usage=result['usage'];details=usage.get('prompt_tokens_details') or {}
        reads=details.get('cached_tokens',usage.get('cached_tokens',0))
        writes=details.get('cache_write_tokens',usage.get('cache_write_tokens',0))
        output_details=usage.get('completion_tokens_details') or {}
        generations=[]
        for choice in result['choices']:
            native = choice['message']
            message = AIMessage(content=native.get('content') or '', additional_kwargs={
                key: native[key] for key in ('reasoning', 'reasoning_content', 'tool_calls') if native.get(key)})
            message.usage_metadata=dict(input_tokens=usage['prompt_tokens'],output_tokens=usage['completion_tokens'],
                total_tokens=usage.get('total_tokens',usage['prompt_tokens']+usage['completion_tokens']),
                input_token_details=dict(cache_read=reads,cache_creation=writes),
                output_token_details=dict(reasoning=output_details.get('reasoning_tokens',0)))
            message.response_metadata.update(model_provider='amazon_bedrock',model_name=self.model_id,
                native_api='InvokeModel',cache_retention='30m',reasoning_effort='max')
            generations.append(ChatGeneration(message=message,generation_info={'finish_reason':choice.get('finish_reason')}))
        return ChatResult(generations=generations,llm_output={'token_usage':usage,'model_name':self.model_id})
