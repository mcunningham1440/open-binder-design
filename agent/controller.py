"""Deployed Deep Agents controller with a required remote sandbox and tracing."""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
import fcntl
import json
import math
import os
from pathlib import Path
import re
import signal
from string import Template
import sys
import time
import tomllib
from uuid import uuid4
from typing import Annotated, NotRequired

from deepagents import (
    GeneralPurposeSubagentProfile,
    HarnessProfile,
    create_deep_agent,
    register_harness_profile,
)
from deepagents.middleware.summarization import SummarizationMiddleware, compute_summarization_defaults
from dotenv import load_dotenv
from langchain.agents.middleware import AgentMiddleware, AgentState, ExtendedModelResponse, ModelRequest, ModelResponse, hook_config
from langchain_core.messages import SystemMessage
from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.errors import GraphRecursionError
from langgraph.types import Command
from langsmith import Client, tracing_context

from agent.sandbox import RemoteSandbox, configured_sandbox, remote_tools, RemoteToolRecoveryMiddleware, validate_campaign_end
from agent.bedrock import ControllerBedrock
from agent.models import chat_model, settings, DEFAULT_MODEL
from infra.inputs import config as experiment_config
from infra.inputs.config import load_plan

PROJECT_ROOT = Path(__file__).resolve().parents[1]
STATE_DIR = PROJECT_ROOT / ".open-binder-design"
SYSTEM_PROMPT = PROJECT_ROOT / "agent" / "prompts" / "remote_controller.txt"
COMPACTION_PROMPT = PROJECT_ROOT / "agent" / "prompts" / "compaction.txt"
DEFAULT_LAUNCH_MESSAGE = "Begin the task described in the system prompt."
# Briefs saved before design counts were persisted always requested 30 designs.
LEGACY_NUM_DESIGNS = 30


class CampaignDeadlineExceeded(BaseException):
    """Stop control flow, like KeyboardInterrupt; provider retries must not swallow it."""


class CampaignEnded(BaseException):
    """Successful explicit termination, including recovery after a lost reply."""

    def __init__(self, receipt):
        self.receipt = receipt
        super().__init__('Campaign ended: ' + receipt['reason'])


def deadline_alarm(signum, frame):
    raise CampaignDeadlineExceeded("Campaign deadline reached; no further execution is allowed")


@dataclass(frozen=True)
class ThreadTiming:
    """Wall-clock budget persisted once per thread, including time while stopped."""

    budget_seconds: float = field(default_factory=lambda: load_plan()['design_budget_seconds'])
    started_at: float = field(default_factory=time.time)

    def __post_init__(self) -> None:
        if not math.isfinite(self.started_at) or self.started_at <= 0:
            raise ValueError("Timer start must be a finite positive epoch time")
        if not math.isfinite(self.budget_seconds) or self.budget_seconds <= 0:
            raise ValueError("time-budget-seconds must be finite and positive")


def thread_timing(thread_id: str, budget_seconds: float | None) -> ThreadTiming:
    """Load or create the thread's timer while its controller lock is held."""
    timers = STATE_DIR / "timers"
    timers.mkdir(exist_ok=True)
    path = timers / f"{thread_id}.json"
    if path.exists():
        timing = ThreadTiming(**json.loads(path.read_text()))
        if budget_seconds is not None and budget_seconds != timing.budget_seconds:
            raise ValueError("This thread already has a time budget; use a new thread to set a different budget")
        return timing
    timing = ThreadTiming() if budget_seconds is None else ThreadTiming(budget_seconds=budget_seconds)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps({"budget_seconds": timing.budget_seconds, "started_at": timing.started_at}))
    temporary.replace(path)
    return timing


def validate_brief(sections: dict) -> dict:
    """Validate saved or supplied sections without consulting today's experiment."""
    required = {"task_line", "target_description", "objective", "environment"}
    if not isinstance(sections, dict) or not required <= sections.keys():
        raise ValueError("Brief requires task_line, target_description, objective and environment")
    if sections.keys() - required - {"additional_objective"}:
        raise ValueError("Unknown brief sections: " + ", ".join(sorted(sections.keys() - required - {"additional_objective"})))
    if any(not isinstance(value, str) for value in sections.values()):
        raise ValueError("Brief sections must be text")
    if any(not sections[name].strip() for name in required):
        raise ValueError("Required brief sections cannot be empty")
    return {"additional_objective": "", **sections}


def remote_system_prompt(sections: dict | None = None, *, budget_seconds: float | None = None,
                         num_designs: int | None = None) -> str:
    """Splice one campaign's variable sections into the shared remote prompt."""
    if sections is None or budget_seconds is None or num_designs is None:
        plan = load_plan()
        if sections is None:
            sections = tomllib.loads((PROJECT_ROOT / plan['brief_file']).read_text(encoding="utf-8"))
        if budget_seconds is None:
            budget_seconds = plan['design_budget_seconds']
        if num_designs is None:
            num_designs = plan['num_designs']
    if not math.isfinite(budget_seconds) or budget_seconds <= 0:
        raise ValueError("time-budget-seconds must be finite and positive")
    if type(num_designs) is not int or num_designs < 1:
        raise ValueError("num-designs must be a positive integer")
    sections = validate_brief(sections)
    values = {name: value.strip().replace("${num_designs}", str(num_designs)) for name, value in sections.items()}
    additional = values.get("additional_objective", "")
    values["additional_objective"] = "\n\n" + additional if additional else ""
    values["budget_hours"] = f"{budget_seconds / 3600:.12g}"
    values["num_designs"] = str(num_designs)
    values["gpu_model"] = experiment_config.gpu_model(json.loads(experiment_config.PLAN.read_text()))
    template = Template(SYSTEM_PROMPT.read_text(encoding="utf-8"))
    if not template.is_valid() or set(template.get_identifiers()) != sections.keys() | {"budget_hours", "num_designs", "gpu_model"}:
        raise ValueError("Remote prompt template must contain the brief section slots, budget_hours, num_designs and gpu_model")
    return template.substitute(values)


def thread_prompt_sections(thread_id: str, sections: dict | None, num_designs: int | None = None) -> tuple[dict, int]:
    """Retain the selected task sections and design count across resumes."""
    if num_designs is not None and (type(num_designs) is not int or num_designs < 1):
        raise ValueError("num-designs must be a positive integer")
    if sections is not None:
        sections = validate_brief(sections)
    path = STATE_DIR / "briefs" / f"{thread_id}.json"
    if path.exists():
        saved = json.loads(path.read_text(encoding="utf-8"))
        saved_count = saved.pop("num_designs", LEGACY_NUM_DESIGNS)
        if type(saved_count) is not int or saved_count < 1:
            raise ValueError("num-designs must be a positive integer")
        saved = validate_brief(saved)
        if sections is not None and sections != saved:
            raise ValueError("This thread already has a brief; use a new thread to change its sections")
        if num_designs is not None and num_designs != saved_count:
            raise ValueError("This thread already has a design count; use a new thread to change it")
        return saved, saved_count
    if sections is None or num_designs is None:
        plan = load_plan()
        if sections is None:
            sections = tomllib.loads((PROJECT_ROOT / plan['brief_file']).read_text(encoding="utf-8"))
        if num_designs is None:
            num_designs = plan['num_designs']
    sections = validate_brief(sections)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps({**sections, "num_designs": num_designs}, indent=2) + "\n", encoding="utf-8")
    temporary.chmod(0o600)
    temporary.replace(path)
    return sections, num_designs


def remember_gpu_jobs(previous: list[str], received: list[str]) -> list[str]:
    """Merge notices and concurrent successful status replies without losing IDs."""
    return list(dict.fromkeys([*previous, *received]))


class RuntimeState(AgentState):
    notified_gpu_jobs: NotRequired[Annotated[list[str], remember_gpu_jobs]]
    campaign_end: NotRequired[dict]


class TimerMiddleware(AgentMiddleware[RuntimeState, ThreadTiming]):
    """Request-only timing/job notices, with delivery saved alongside the model reply."""

    state_schema = RuntimeState

    def __init__(self, backend: RemoteSandbox):
        self.backend = backend

    @hook_config(can_jump_to=['end'])
    def before_model(self, state, runtime):
        if state.get('campaign_end'):
            return {'jump_to': 'end'}

    @hook_config(can_jump_to=['end'])
    async def abefore_model(self, state, runtime):
        return self.before_model(state, runtime)

    def timed_request(self, request: ModelRequest[ThreadTiming]) -> tuple[ModelRequest, list[str]]:
        timing = request.runtime.context
        if time.time() >= timing.started_at + timing.budget_seconds:
            raise CampaignDeadlineExceeded("Campaign deadline reached")
        notified = request.state.get("notified_gpu_jobs", [])
        notice = ""
        try:
            pending = self.backend.call("job_notices", notified_ids=notified)
        except (OSError, ValueError):
            notice = ("GPU job notice check unavailable; job status is unknown. "
                      "Use gpu_job_status to check outstanding jobs.\n")
        else:
            jobs = pending["jobs"]
            if jobs:
                for succeeded, heading, guidance in (
                    (False, "GPU job failures:",
                     "Inspect gpu_job_status for details; completed outputs may still be usable."),
                    (True, "GPU jobs completed successfully:",
                     "Inspect gpu_job_status for details and validate the required outputs."),
                ):
                    group = [job for job in jobs if (job['state'] == 'succeeded') == succeeded]
                    if group:
                        notice += heading + "\n" + "".join(
                            f"- {job['job_name'] or job['id']} (job_id={job['id']}): {job['state']}, "
                            f"exit_code={job['exit_code'] if job['exit_code'] is not None else 'unknown'}.\n"
                            for job in group
                        ) + guidance + "\n"
                if pending["more"]:
                    notice += "More GPU job notices will follow on the next turn.\n"
                notified = [*notified, *(job["id"] for job in jobs)]
        # The lookup consumes campaign time too; refresh and enforce afterwards.
        elapsed = max(0.0, time.time() - timing.started_at)
        remaining = max(0.0, timing.budget_seconds - elapsed)
        if remaining <= 0:
            raise CampaignDeadlineExceeded("Campaign deadline reached")
        reminder = ''
        if remaining <= 5400:
            reminder = f"You have {max(1, round(remaining / 60))} minutes to wrap up your task. "
            reminder += (
                "You now have the option to terminate the campaign whenever you believe there is no time for further productive work. "
                "You are not obligated to terminate at any time--the harness will do so automatically when the clock runs out, "
                "with your saved files as the submission. If you do terminate, update and double-check your outputs first, "
                "then end the run by calling `end_campaign` as your only tool call, with a brief `reason` explaining why no "
                "further productive work fits in the remaining time.\n"
                if remaining <= 3600 else (
                    "Prioritize the most useful remaining work, "
                    "and aim for your final GPU runs to finish during the last hour. "
                    "**Continue to work even if you believe the marginal value of remaining work is limited.**\n"))
        text = (
            "<run_timer>\n"
            f"Time elapsed: {elapsed:.0f} seconds\n"
            f"Time remaining: {remaining:.0f} seconds\n"
            + reminder
            + notice
            + "</run_timer>"
        )
        system = request.system_message or SystemMessage(content="")
        updated = system.model_copy(update={
            "content": [*system.content_blocks, {"type": "text", "text": text}],
        })
        return request.override(system_message=updated), notified

    def wrap_model_call(
        self, request: ModelRequest[ThreadTiming], handler: Callable[[ModelRequest], ModelResponse],
    ) -> ExtendedModelResponse:
        updated, notified = self.timed_request(request)
        return ExtendedModelResponse(model_response=handler(updated),
                                     command=Command(update={"notified_gpu_jobs": notified}))

    async def awrap_model_call(
        self, request: ModelRequest[ThreadTiming], handler: Callable[[ModelRequest], Awaitable[ModelResponse]],
    ) -> ExtendedModelResponse:
        updated, notified = await asyncio.to_thread(self.timed_request, request)
        return ExtendedModelResponse(model_response=await handler(updated),
                                     command=Command(update={"notified_gpu_jobs": notified}))


def configure() -> tuple[str, str]:
    """Read local configuration without overriding deployment environment values."""
    load_dotenv(PROJECT_ROOT / ".env")
    required = ("LANGSMITH_API_KEY",)
    missing = [name for name in required if not os.environ.get(name, "").strip()]
    if missing:
        raise ValueError("Set these in .env or the environment: " + ", ".join(missing))
    # Every live controller invocation must be traced, irrespective of inherited flags.
    os.environ["LANGSMITH_TRACING"] = "true"
    os.environ["LANGSMITH_TRACING_SAMPLING_RATE"] = "1.0"
    project = os.environ.get("LANGSMITH_PROJECT") or "open-binder-design"
    model_id, _ = settings()
    return model_id, project


def build_agent(model, checkpointer, backend: RemoteSandbox, prompt_sections: dict | None = None,
                *, budget_seconds: float | None = None, num_designs: int | None = None):
    """Assemble the controller harness with its model and checkpointer."""
    if not isinstance(backend, RemoteSandbox):
        raise ValueError("The controller requires a remote sandbox backend")
    excluded = {"AnthropicPromptCachingMiddleware"}
    if isinstance(model, ControllerBedrock):
        excluded.add("BedrockPromptCachingMiddleware")
    register_harness_profile(
        "amazon_bedrock",
        HarnessProfile(
            general_purpose_subagent=GeneralPurposeSubagentProfile(enabled=False),
            excluded_middleware=frozenset(excluded),
        ),
    )
    summary_defaults = compute_summarization_defaults(model)
    # Keep old file arguments stable for native prefix caching. Preserve the
    # factory's compaction thresholds and full-history summary input budget.
    summarization = SummarizationMiddleware(
        model=model,
        backend=backend,
        summary_prompt=COMPACTION_PROMPT.read_text(),
        trigger=summary_defaults["trigger"],
        keep=summary_defaults["keep"],
        trim_tokens_to_summarize=None,
        truncate_args_settings=None,
    )
    return create_deep_agent(
        model=model,
        tools=remote_tools(backend),
        system_prompt=remote_system_prompt(prompt_sections, budget_seconds=budget_seconds, num_designs=num_designs),
        backend=backend,
        middleware=[summarization, TimerMiddleware(backend), RemoteToolRecoveryMiddleware()],
        context_schema=ThreadTiming,
        subagents=[],
        checkpointer=checkpointer,
        name="open-binder-design",
    )


def thread_model(thread_id, model_id, region):
    """A follow-up cannot silently change the model or endpoint of a saved run."""
    path = STATE_DIR / 'models' / (thread_id + '.json')
    selected = {'model': model_id, 'region': region}
    if path.exists():
        if json.loads(path.read_text()) != selected:
            raise ValueError('Thread model/region is immutable; use a new thread to change models')
        return
    if (STATE_DIR / 'timers' / (thread_id + '.json')).exists() and model_id != DEFAULT_MODEL:
        raise ValueError('Legacy threads used Kimi K3; use a new thread for another model')
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix('.tmp')
    temporary.write_text(json.dumps(selected) + '\n')
    temporary.replace(path)


def invoke_turns(agent, inputs, config, timing):
    """Close a trace after each tool batch; resume the same durable graph state."""
    snapshot = agent.get_state(config)
    # LangGraph counts checkpoint supersteps, including the input checkpoint.
    # Keep one recursion allowance across trace boundaries, not one per turn.
    stop = (snapshot.metadata or {}).get('step', -2) + config['recursion_limit'] + 2
    invocation = str(uuid4())
    turn = 0
    while True:
        step = (snapshot.metadata or {}).get('step', -2)
        remaining = stop - step - 2
        if step >= stop:
            raise GraphRecursionError('Controller invocation reached its graph step limit')
        turn += 1
        # Resuming has no input superstep. At the last two steps, single-step
        # the checkpoint so LangGraph's minimum recursion_limit=1 cannot add work.
        result = agent.invoke(inputs, config={**config, 'recursion_limit': max(1, remaining),
            'run_name': 'agent.turn', 'tags': ['agent-turn'], 'metadata': {
                **config.get('metadata', {}), 'phase': 'design', 'trace_kind': 'agent_turn',
                'invocation_id': invocation, 'turn_index': turn, 'checkpoint_step': step}},
            context=timing, durability='sync', interrupt_after='*' if remaining < 1 else ['tools'])
        snapshot = agent.get_state(config)
        if result.get('campaign_end') or not snapshot.next:
            return result
        # A static checkpoint boundary is not a supervisor continuation or retry.
        inputs = None


def run(message: str | None, thread_id: str, max_steps: int | None = None, time_budget_seconds: float | None = None,
        input_id: str | None = None, prompt_sections: dict | None = None, num_designs: int | None = None) -> str:
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", thread_id):
        raise ValueError("Thread ID must be 1–64 letters, numbers, underscores, or hyphens")
    if max_steps is not None and max_steps < 1:
        raise ValueError("max-steps must be positive")
    if time_budget_seconds is not None and (not math.isfinite(time_budget_seconds) or time_budget_seconds <= 0):
        raise ValueError("time-budget-seconds must be finite and positive")
    if num_designs is not None and (type(num_designs) is not int or num_designs < 1):
        raise ValueError("num-designs must be a positive integer")
    backend = configured_sandbox(STATE_DIR, thread_id)
    from agent.tracing import activate_project
    activate_project(backend.config)
    model_id, project = configure()
    locks = STATE_DIR / "locks"
    locks.mkdir(parents=True, exist_ok=True)
    with (locks / f"{thread_id}.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError("This thread already has a running controller") from None
        client = Client(tracing_sampling_rate=1.0)
        old_handler = signal.getsignal(signal.SIGALRM)
        try:
            thread_model(thread_id, model_id, settings()[1])
            prompt_sections, num_designs = thread_prompt_sections(thread_id, prompt_sections, num_designs)
            timing = thread_timing(thread_id, time_budget_seconds)
            registration = backend.register(timing, num_designs=num_designs)
            if registration.get('campaign_end'):
                raise CampaignEnded(validate_campaign_end(registration['campaign_end'], thread_id,
                                                          timing.started_at, timing.budget_seconds))
            remaining = timing.started_at + timing.budget_seconds - time.time()
            if remaining <= 0:
                raise CampaignDeadlineExceeded("Campaign deadline reached; use a new thread for a new campaign")
            signal.signal(signal.SIGALRM, deadline_alarm)
            signal.setitimer(signal.ITIMER_REAL, remaining)
            with SqliteSaver.from_conn_string(str(STATE_DIR / "checkpoints.sqlite")) as saver:
                model = chat_model(model_id)
                agent = build_agent(model, saver, backend, prompt_sections,
                                    budget_seconds=timing.budget_seconds, num_designs=num_designs)
                step_limit = max_steps if max_steps is not None else max(1, math.ceil(timing.budget_seconds / 5))
                config = {"configurable": {"thread_id": thread_id}, "recursion_limit": step_limit}
                snapshot = agent.get_state(config)
                if message is None and not snapshot.values:
                    raise ValueError("No saved state for this thread; supply an initial message")
                if input_id and any(m.id == input_id for m in snapshot.values.get('messages', [])):
                    if not snapshot.next:
                        return snapshot.values['messages'][-1].text
                    message = None
                print(f"Thread: {thread_id}\nWorkspace: remote:/workspace", file=sys.stderr)
                with tracing_context(
                    enabled=True,
                    client=client,
                    project_name=project,
                    metadata={
                        "thread_id": thread_id, "campaign_id": thread_id,
                        "time_budget_seconds": timing.budget_seconds,
                        "timer_started_at": timing.started_at,
                        "num_designs": num_designs,
                        "model_id": model_id, "reasoning_effort": "max",
                        "phase": "design",
                    },
                    tags=["open-binder-design", "controller"],
                ):
                    result = invoke_turns(agent,
                        {"messages": [{"role": "user", "content": message, **({'id': input_id} if input_id else {})}]} if message is not None else None,
                        config, timing,
                    )
                if result.get('campaign_end'):
                    raise CampaignEnded(result['campaign_end'])
                return result["messages"][-1].text
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0)
            signal.signal(signal.SIGALRM, old_handler)
            client.flush(timeout=10)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("message", nargs="?", help="Task or follow-up message (default: begin the system-prompt task)")
    parser.add_argument("--thread", help="Reuse this thread's workspace and conversation")
    parser.add_argument("--resume", action="store_true", help="Continue a saved interrupted run without adding a message")
    parser.add_argument("--max-steps", type=int,
                        help="Maximum graph steps per invocation (default: saved campaign budget / 5 seconds, rounded up)")
    parser.add_argument("--brief-file", help="TOML variable sections (new-thread default: brief_file in config/experiment.json)")
    parser.add_argument("--num-designs", type=int,
                        help="Design count (new-thread default: num_designs in config/experiment.json; saved threads retain their count)")
    parser.add_argument(
        "--time-budget-seconds", type=float,
        help="Enforced budget (new-thread default: design_budget_seconds in config/experiment.json; saved threads retain their clock)",
    )
    args = parser.parse_args()
    if args.resume:
        if args.message is not None or not args.thread:
            parser.error("--resume requires --thread and no message")
    elif args.message is None:
        args.message = DEFAULT_LAUNCH_MESSAGE
    elif not args.message:
        parser.error("Message must not be empty")
    try:
        sections = tomllib.loads(Path(args.brief_file).read_text(encoding="utf-8")) if args.brief_file else None
        print(run(args.message, args.thread or uuid4().hex, args.max_steps, args.time_budget_seconds,
                  prompt_sections=sections, num_designs=args.num_designs))
    except GraphRecursionError:
        parser.exit(2, "Step limit reached. Use --resume --thread THREAD to continue the saved run.\n")
    except CampaignDeadlineExceeded as exc:
        parser.exit(3, f"{exc}. Saved files and job records are retained.\n")
    except CampaignEnded as exc:
        print(str(exc))
    except (ValueError, OSError) as exc:
        parser.exit(2, f"Error: {exc}\n")
    except KeyboardInterrupt:
        parser.exit(130, "Interrupted. Use --resume --thread THREAD to continue the saved run.\n")


if __name__ == "__main__":
    main()
