"""Labelled deadline control: real controller/graph, delayed native transport only.

No paid model invocation is made. A real wall-clock alarm must interrupt the
transport, independently of whether a model would choose tools or finish early.
"""
import runpy
import time
from types import SimpleNamespace

MARKER = 'CONTROL: delayed native InvokeModel transport entered'


def delayed_invoke(**request):
    assert request.get('modelId') and request.get('body')
    print(MARKER, flush=True)
    time.sleep(60)
    raise AssertionError('Controller deadline did not interrupt the transport')


if __name__ == '__main__':
    from agent import controller

    original = controller.chat_model

    def controlled_model(*args, **kwargs):
        kwargs['client'] = SimpleNamespace(invoke_model=delayed_invoke)
        return original(*args, **kwargs)

    controller.chat_model = controlled_model
    runpy.run_module('infra.runtime.controller', run_name='__main__')
