"""Deep Agents sandbox protocol over the campaign's private HTTPS endpoint."""

import base64
from contextvars import ContextVar
import hashlib
import json
import math
import os
from pathlib import Path
import shlex
import ssl
import time
from typing import Any
import urllib.error
import urllib.request

from deepagents.backends.sandbox import BaseSandbox
from deepagents.backends.protocol import ExecuteResponse, FileDownloadResponse, FileUploadResponse
from langchain_core.tools import tool
from langchain.tools import ToolRuntime
from langchain.agents.middleware import AgentMiddleware
from langchain_core.messages import AIMessage, ToolMessage
from langgraph.types import Command
from langsmith.run_helpers import get_current_run_tree, get_tracing_context
from langsmith import trace

RPC_CONTEXT = ContextVar('sandbox_tool_request', default=None)


class CampaignEndUncertain(ConnectionError):
    """Recover the trusted stop receipt before allowing another model turn."""


def validate_campaign_end(receipt, thread, started_at, budget_seconds):
    """Check a trusted host receipt against the immutable campaign clock."""
    if not isinstance(receipt, dict) or receipt.get('thread') != thread:
        raise ValueError('Invalid campaign-end identity')
    accepted = receipt.get('accepted_at')
    if (receipt.get('started_at') != started_at or receipt.get('budget_seconds') != budget_seconds
            or receipt.get('deadline') != started_at + budget_seconds
            or type(accepted) not in (int, float) or not math.isfinite(accepted)
            or accepted < started_at or not 0 < started_at + budget_seconds - accepted <= 3600
            or not isinstance(receipt.get('reason'), str) or not receipt['reason'].strip()):
        raise ValueError('Invalid campaign-end timing or reason')
    return receipt


def mixed_end_call(request):
    message = next(m for m in reversed(request.state['messages']) if isinstance(m, AIMessage))
    return len(message.tool_calls) != 1 and any(c['name'] == 'end_campaign' for c in message.tool_calls)


def tool_request_identity(request):
    # ToolNode executes calls from the latest assistant message. Its checkpointed
    # ID survives retries; provider tool-call labels can repeat on later turns.
    message = next((m for m in reversed(request.state['messages']) if isinstance(m, AIMessage)), None)
    if message is None or not message.id:
        raise ValueError('Remote tool execution requires a persisted assistant-message ID')
    calls = [call for call in message.tool_calls if call['id'] == request.tool_call['id']]
    if len(calls) != 1 or calls[0]['name'] != request.tool_call['name']:
        raise ValueError('Remote tool call must uniquely belong to the latest assistant message')
    return [message.id, request.tool_call['id'], 0]


class RemoteToolRecoveryMiddleware(AgentMiddleware):
    """Stable RPC identities across graph retries; expose recoverable tool errors."""

    def wrap_tool_call(self, request, handler):
        if mixed_end_call(request):
            return ToolMessage(content='No tools executed: call end_campaign alone, after saving and checking outputs.',
                               tool_call_id=request.tool_call['id'], name=request.tool_call['name'], status='error')
        token = RPC_CONTEXT.set(tool_request_identity(request))
        try:
            return handler(request)
        except CampaignEndUncertain:
            raise
        except (ValueError, OSError) as exc:
            return ToolMessage(content='Tool failed: ' + str(exc) +
                '\nInspect files/job state before retrying a side effect whose outcome is uncertain.',
                tool_call_id=request.tool_call['id'], name=request.tool_call['name'], status='error')
        finally:
            RPC_CONTEXT.reset(token)

    async def awrap_tool_call(self, request, handler):
        if mixed_end_call(request):
            return ToolMessage(content='No tools executed: call end_campaign alone, after saving and checking outputs.',
                               tool_call_id=request.tool_call['id'], name=request.tool_call['name'], status='error')
        token = RPC_CONTEXT.set(tool_request_identity(request))
        try:
            return await handler(request)
        except CampaignEndUncertain:
            raise
        except (ValueError, OSError) as exc:
            return ToolMessage(content='Tool failed: ' + str(exc) +
                '\nInspect files/job state before retrying an uncertain side effect.',
                tool_call_id=request.tool_call['id'], name=request.tool_call['name'], status='error')
        finally:
            RPC_CONTEXT.reset(token)


class RemoteSandbox(BaseSandbox):
    def __init__(self, config: dict, thread_id: str):
        self.config = config
        self.thread_id = thread_id
        self.tls = ssl.create_default_context(cadata=config["certificate"])
        self.deadline = None

    @property
    def id(self) -> str:
        return self.thread_id

    def call(self, operation: str, **params):
        if get_current_run_tree() is None:
            from agent.tracing import activate_project
            activate_project(self.config)
            # Calls outside an agent/evaluator invocation are lifecycle work.
            # Give them a named root instead of a bare sandbox tool "turn".
            with trace('lifecycle.' + operation, run_type='chain',
                    project_name=self.config.get('TracingProject', {}).get('name') or
                        get_tracing_context().get('project_name') or os.environ.get('LANGSMITH_PROJECT') or 'open-binder-design',
                    inputs={'operation': operation, 'workspace_thread': self.thread_id},
                    metadata={'thread_id': self.thread_id, 'campaign_id': self.thread_id,
                              'workspace_thread': self.thread_id, 'phase': 'lifecycle',
                              'trace_kind': 'lifecycle', 'operation': operation},
                    tags=['lifecycle']) as span:
                result = self._call(operation, **params)
                span.end(outputs={'completed': True})
                return result
        return self._call(operation, **params)

    def _call(self, operation: str, **params):
        current = get_current_run_tree()
        identity = RPC_CONTEXT.get()
        if identity is not None:
            identity[2] += 1
            params['request_id'] = hashlib.sha256(json.dumps([self.thread_id, *identity]).encode()).hexdigest()
        body = json.dumps({"thread_id": self.thread_id, **params,
                           "trace_headers": current.to_headers() if current else {}}).encode()
        request = urllib.request.Request(self.config["endpoint"] + "/" + operation, data=body,
            headers={"Content-Type": "application/json", "Authorization": "Bearer " + self.config["token"]})
        timeout = min(3700, params.get("timeout", 120) + 15) if operation == "execute" else 360 if operation == "finalize" else 30
        if operation == "job_notices":
            timeout = 2  # Lightweight per-turn lookup; no logs, waiting or retries.
        if operation == "end_campaign":
            timeout = 90  # CPU submission audit is capped at 60s plus bounded Docker cleanup.
        if operation == "status":
            wait = max(0, min(300, int(params.get("wait_seconds", 0))))
            if self.deadline is not None:
                wait = min(wait, max(0, self.deadline - time.time()))
            timeout = wait + 15  # Bounded response/log overhead after the server wait.
        if self.deadline is not None and operation not in ("status", "cancel", "register", "finalize", "end_campaign"):
            timeout = max(.1, min(timeout, self.deadline - time.time() + 2))
        # Never automatically replay execution after an ambiguous connection failure.
        try:
            with urllib.request.urlopen(request, context=self.tls, timeout=timeout) as response:
                return json.load(response)
        except urllib.error.HTTPError as exc:
            detail = json.loads(exc.read()).get("error", str(exc))
            raise ValueError(detail) from None

    def register(self, timing, *, num_designs=None):
        params = {} if num_designs is None else {'num_designs': num_designs}
        result = self.call("register", started_at=timing.started_at, budget_seconds=timing.budget_seconds, **params)
        self.deadline = result["deadline"]
        return result

    def execute(self, command: str, *, timeout: int | None = None) -> ExecuteResponse:
        return ExecuteResponse(**self.call("execute", command=command, timeout=timeout or 120))

    def upload_files(self, files: list[tuple[str, bytes]]) -> list[FileUploadResponse]:
        return [FileUploadResponse(path=path, **self.call("upload", path=path,
                content=base64.b64encode(content).decode())) for path, content in files]

    def download_files(self, paths: list[str]) -> list[FileDownloadResponse]:
        results = []
        for path in paths:
            result = self.call("download", path=path)
            content = result.pop("content", None)
            results.append(FileDownloadResponse(path=path,
                content=base64.b64decode(content) if content is not None else None, **result))
        return results


def remote_tools(backend: RemoteSandbox):
    @tool
    def end_campaign(reason: str, runtime: ToolRuntime[Any]) -> Command | ToolMessage:
        """End design search when no further productive work fits in the final 60 minutes.

        Optional and irreversible. Save and double-check all outputs first; inspect
        or cancel outstanding GPU jobs and wait for their confirmed terminal state.
        The sandbox rejects incomplete or unusable CSV, poses and reports with
        repair instructions; correct them and retry within the original deadline.
        Call this tool alone. Give a brief reason. Accepted termination freezes saved
        files as the submission and starts normal archival and separate evaluation.
        """
        try:
            result = backend.call('end_campaign', reason=reason)
        except (ValueError, OSError) as exc:
            raise CampaignEndUncertain('Campaign-end outcome requires recovery before further model calls') from exc
        if 'rejected' in result:
            return ToolMessage(content=result['rejected'], tool_call_id=runtime.tool_call_id,
                               name='end_campaign', status='error')
        timing = runtime.context
        receipt = validate_campaign_end(result['campaign_end'], backend.thread_id,
                                        timing.started_at, timing.budget_seconds)
        return Command(update={'campaign_end': receipt, 'messages': [ToolMessage(
            content='Campaign ended. Saved outputs are frozen for archival and evaluation.',
            tool_call_id=runtime.tool_call_id, name='end_campaign')]})

    @tool
    def submit_gpu_job(job_name: str, environment: str, command: str, timeout_seconds: int = 1800) -> dict:
        """Run arbitrary shell code asynchronously in an installed GPU model environment.

        Read /data/TOOLS.md for model purposes, environments and guides.
        All jobs share /workspace with the file and execute tools. One GPU job runs at a
        time. Use the linked /data/model-guides/ files for commands. Same job_name and arguments are
        idempotent across controller resumes; new computations require new names.
        Jobs cannot outlive the campaign deadline. No instance provisioning occurs.
        """
        return backend.call("submit", job_name=job_name, environment=environment,
                            command=command, timeout_seconds=timeout_seconds)

    @tool
    def gpu_job_status(job_id: str, runtime: ToolRuntime[Any], wait_seconds: int = 0) -> dict | Command:
        """Return durable state, exit code, and available log tail; wait up to 300 seconds.

        Waits end early on terminal state, monitoring trouble, or the campaign/running
        job deadline. wait_reason explains the return; a deadline alone does not
        confirm that execution stopped. Use wait_seconds=0 for an immediate check.
        Use this tool for completion, never shell sleep loops or expected file counts.
        Inspect the existing job on monitoring trouble before submitting replacement work.
        Outputs are already in /workspace at the paths chosen by the job command.
        """
        result = backend.call("status", job_id=job_id, wait_seconds=wait_seconds)
        if result['state'] == 'succeeded':
            # Acknowledge only with the checkpointed tool reply, never on the
            # server read: a lost response must remain eligible for a notice.
            return Command(update={'notified_gpu_jobs': [result['id']], 'messages': [ToolMessage(
                content=json.dumps(result), tool_call_id=runtime.tool_call_id, name='gpu_job_status')]})
        return result

    @tool
    def cancel_gpu_job(job_id: str) -> dict:
        """Cancel a queued or running GPU job and terminate its entire container."""
        return backend.call("cancel", job_id=job_id)

    @tool
    def score_ipsae(pae_file: str, chains_file: str, binder_chain: str, target_chains: list[str]) -> dict:
        """Score PAE and explicit token-chain labels inside the remote workspace.

        PAE may be npy/npz/json; chains_file is a JSON list in exact token order.
        Reports both directional scores and their minimum. This is confidence,
        not experimental binding evidence. Convert predictor outputs explicitly.
        """
        command = shlex.join(["python", "-m", "evaluation.ipsae", "--pae", pae_file,
            "--chains", chains_file, "--binder", binder_chain, "--targets", *target_chains])
        result = backend.execute(command)
        if result.exit_code:
            raise ValueError(result.output)
        return json.loads(result.output)

    return [submit_gpu_job, gpu_job_status, cancel_gpu_job, score_ipsae, end_campaign]


def configured_sandbox(state_dir: Path, thread_id: str) -> RemoteSandbox:
    config = state_dir / "sandbox.json"
    if not config.is_file():
        raise ValueError("Remote sandbox configuration is required; deploy the controller and sandbox before running the agent")
    return RemoteSandbox(json.loads(config.read_text()), thread_id)
