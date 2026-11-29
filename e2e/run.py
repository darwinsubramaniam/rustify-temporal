"""End-to-end tests: the official Temporal Python SDK against rustify-temporal.

Usage:  uv run --project e2e python e2e/run.py [path/to/rustify-temporal]
        uv run --project e2e python e2e/run.py --addr host:port
Starts the server on a free port with a fresh database, runs every test, restarts the server
once to check nothing is lost, and exits non-zero if anything failed. With --addr it runs
against an already-running server instead and skips the restart check.
"""

import asyncio
import os
import socket
import subprocess
import sys
import tempfile
import time
import traceback
import uuid
from datetime import timedelta
from pathlib import Path

from temporalio.api.enums.v1 import EventType
from temporalio.api.namespace.v1 import NamespaceConfig
from temporalio.api.workflowservice.v1 import UpdateNamespaceRequest
from temporalio.client import (
    Client,
    WorkflowExecutionStatus,
    WorkflowFailureError,
    WorkflowUpdateFailedError,
    WorkflowUpdateStage,
)
from temporalio.common import SearchAttributeKey, SearchAttributePair, TypedSearchAttributes
from temporalio.exceptions import ActivityError, ApplicationError, TimeoutError as TemporalTimeoutError
from temporalio.service import RPCError
from temporalio.worker import Worker

sys.path.insert(0, str(Path(__file__).parent))
import workflows as w  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
TQ = "e2e-queue"


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Server:
    def __init__(self, binary: str, port: int, db: str, log: Path):
        self.binary, self.port, self.db, self.log = binary, port, db, log
        self.proc: subprocess.Popen | None = None

    def start(self) -> None:
        f = open(self.log, "a")
        env = dict(os.environ, RUST_LOG=os.environ.get("RUST_LOG", "info"))
        self.proc = subprocess.Popen(
            [self.binary, "--port", str(self.port), "--db", self.db], stdout=f, stderr=f, env=env
        )
        deadline = time.time() + 15
        while time.time() < deadline:
            try:
                with socket.create_connection(("127.0.0.1", self.port), timeout=0.2):
                    return
            except OSError:
                time.sleep(0.1)
        raise RuntimeError("server did not start")

    def stop(self) -> None:
        if self.proc:
            self.proc.terminate()
            try:
                self.proc.wait(5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
            self.proc = None


def wid(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


async def t_hello(c: Client):
    r = await c.execute_workflow(w.HelloWorkflow.run, "Temporal", id=wid("hello"), task_queue=TQ)
    assert r == "Hello, Temporal!", r


async def t_activity_retry(c: Client):
    r = await c.execute_workflow(w.RetryWorkflow.run, "k1", id=wid("retry"), task_queue=TQ)
    assert r == "ok after 3 attempts", r


async def t_activity_failure(c: Client):
    try:
        await c.execute_workflow(w.FailingActivityWorkflow.run, id=wid("actfail"), task_queue=TQ)
        raise AssertionError("expected failure")
    except WorkflowFailureError as e:
        assert isinstance(e.cause, ActivityError), repr(e.cause)
        assert isinstance(e.cause.cause, ApplicationError) and e.cause.cause.type == "BadThing", repr(e.cause.cause)


async def t_signal_query(c: Client):
    h = await c.start_workflow(w.SignalQueryWorkflow.run, id=wid("sigq"), task_queue=TQ)
    await h.signal(w.SignalQueryWorkflow.add, "a")
    await h.signal(w.SignalQueryWorkflow.add, "b")
    for _ in range(50):
        if await h.query(w.SignalQueryWorkflow.count) == 2:
            break
        await asyncio.sleep(0.1)
    assert await h.query(w.SignalQueryWorkflow.count) == 2
    await h.signal(w.SignalQueryWorkflow.finish)
    assert await h.result() == ["a", "b"]
    # Queries still work after the workflow closed.
    assert await h.query(w.SignalQueryWorkflow.count) == 2


async def t_signal_with_start(c: Client):
    i = wid("sws")
    h = await c.start_workflow(
        w.SignalQueryWorkflow.run, id=i, task_queue=TQ, start_signal="add", start_signal_args=["first"]
    )
    await h.signal(w.SignalQueryWorkflow.finish)
    assert await h.result() == ["first"]


async def t_timer(c: Client):
    t0 = time.time()
    r = await c.execute_workflow(w.TimerWorkflow.run, 1.5, id=wid("timer"), task_queue=TQ)
    took = time.time() - t0
    assert r.startswith("slept 1."), r
    assert 1.4 <= took < 6, took


async def t_child(c: Client):
    assert await c.execute_workflow(w.ParentWorkflow.run, 5, id=wid("parent"), task_queue=TQ) == 20


async def t_continue_as_new(c: Client):
    h = await c.start_workflow(w.LoopWorkflow.run, 0, id=wid("loop"), task_queue=TQ)
    assert await h.result() == 3
    d = await c.get_workflow_handle(h.id).describe()
    assert d.status == WorkflowExecutionStatus.COMPLETED and d.run_id != h.result_run_id


async def t_cancel(c: Client):
    h = await c.start_workflow(w.CancellableWorkflow.run, id=wid("cancel"), task_queue=TQ)
    await asyncio.sleep(0.5)
    await h.cancel()
    assert await h.result() == "cleaned up after cancel"


async def t_cancel_activity(c: Client):
    r = await c.execute_workflow(w.CancelActivityWorkflow.run, id=wid("cancelact"), task_queue=TQ)
    assert r == "CancelledError", r


async def t_terminate(c: Client):
    h = await c.start_workflow(w.CancellableWorkflow.run, id=wid("term"), task_queue=TQ)
    await asyncio.sleep(0.3)
    await h.terminate("test")
    d = await h.describe()
    assert d.status == WorkflowExecutionStatus.TERMINATED, d.status
    try:
        await h.result()
        raise AssertionError("expected failure")
    except WorkflowFailureError:
        pass


async def t_heartbeat(c: Client):
    assert await c.execute_workflow(w.HeartbeatWorkflow.run, id=wid("hb"), task_queue=TQ) == 20


async def t_activity_timeout_retry(c: Client):
    r = await c.execute_workflow(w.TimeoutRetryWorkflow.run, id=wid("tmo"), task_queue=TQ)
    assert r == "attempt 2", r


async def t_signal_external(c: Client):
    target = await c.start_workflow(w.SignalQueryWorkflow.run, id=wid("target"), task_queue=TQ)
    assert await c.execute_workflow(w.SignalSenderWorkflow.run, target.id, id=wid("sender"), task_queue=TQ) == "sent"
    assert await target.result() == ["from-another-workflow"]


async def t_workflow_failure(c: Client):
    try:
        await c.execute_workflow(w.FailingWorkflow.run, id=wid("wffail"), task_queue=TQ)
        raise AssertionError("expected failure")
    except WorkflowFailureError as e:
        assert isinstance(e.cause, ApplicationError) and "gave up" in e.cause.message, repr(e.cause)


async def t_workflow_retry(c: Client):
    from temporalio.common import RetryPolicy

    r = await c.execute_workflow(
        w.RetryingWorkflow.run,
        id=wid("wfretry"),
        task_queue=TQ,
        retry_policy=RetryPolicy(initial_interval=timedelta(milliseconds=100)),
    )
    assert r == 3, r


async def t_already_started(c: Client):
    from temporalio.exceptions import WorkflowAlreadyStartedError

    i = wid("dup")
    h = await c.start_workflow(w.SignalQueryWorkflow.run, id=i, task_queue=TQ)
    try:
        await c.start_workflow(w.SignalQueryWorkflow.run, id=i, task_queue=TQ)
        raise AssertionError("expected WorkflowAlreadyStartedError")
    except WorkflowAlreadyStartedError:
        pass
    await h.signal(w.SignalQueryWorkflow.finish)
    await h.result()


async def t_many_activities(c: Client):
    assert await c.execute_workflow(w.ManyActivitiesWorkflow.run, 25, id=wid("many"), task_queue=TQ) == 25


async def t_local_activity(c: Client):
    assert (
        await c.execute_workflow(w.LocalActivityWorkflow.run, "local", id=wid("la"), task_queue=TQ) == "Hello, local!"
    )


async def t_describe_list(c: Client):
    i = wid("listme")
    await c.execute_workflow(w.HelloWorkflow.run, "x", id=i, task_queue=TQ)
    d = await c.get_workflow_handle(i).describe()
    assert d.status == WorkflowExecutionStatus.COMPLETED and d.workflow_type == "HelloWorkflow"
    found = [x async for x in c.list_workflows(f"WorkflowId = '{i}'")]
    assert len(found) == 1 and found[0].id == i, found
    n = await c.count_workflows("WorkflowType = 'HelloWorkflow' AND ExecutionStatus = 'Completed'")
    assert n.count >= 1, n
    hist = await c.get_workflow_handle(i).fetch_history()
    assert len(hist.events) >= 5


async def t_search_attributes(c: Client):
    await c.workflow_service.update_namespace(
        UpdateNamespaceRequest(
            namespace="default",
            config=NamespaceConfig(custom_search_attribute_aliases={"Keyword02": "E2eColor", "Int02": "E2eSize"}),
        )
    )
    color, size = SearchAttributeKey.for_keyword("E2eColor"), SearchAttributeKey.for_int("E2eSize")
    i = wid("searchable")
    attrs = TypedSearchAttributes([SearchAttributePair(color, "red"), SearchAttributePair(size, 3)])
    await c.execute_workflow(w.HelloWorkflow.run, "x", id=i, task_queue=TQ, search_attributes=attrs)
    found = [x async for x in c.list_workflows(f"E2eColor = 'red' AND E2eSize BETWEEN 2 AND 5 AND WorkflowId = '{i}'")]
    assert [x.id for x in found] == [i], found
    assert found[0].typed_search_attributes.get(color) == "red", found[0].typed_search_attributes
    n = await c.count_workflows(f"E2eColor STARTS_WITH 're' AND WorkflowId = '{i}' GROUP BY ExecutionStatus")
    assert n.count == 1 and [g.group_values for g in n.groups] == [["Completed"]], n
    try:
        await c.count_workflows("NoSuchAttribute = 1")
        raise AssertionError("expected an invalid query")
    except RPCError as e:
        assert e.message == "invalid query: invalid search attribute: NoSuchAttribute", e.message


async def t_unknown_workflow(c: Client):
    try:
        await c.get_workflow_handle("does-not-exist").describe()
        raise AssertionError("expected not found")
    except RPCError as e:
        assert "not found" in e.message.lower(), e.message


async def t_execution_timeout(c: Client):
    try:
        await c.execute_workflow(
            w.CancellableWorkflow.run, id=wid("wftimeout"), task_queue=TQ, execution_timeout=timedelta(seconds=1)
        )
        raise AssertionError("expected timeout")
    except WorkflowFailureError as e:
        assert isinstance(e.cause, TemporalTimeoutError), repr(e.cause)


async def t_update(c: Client):
    h = await c.start_workflow(w.UpdateWorkflow.run, id=wid("update"), task_queue=TQ)
    assert await h.execute_update(w.UpdateWorkflow.add, "a") == 1
    # Rejected by the validator: nothing is written to the history.
    try:
        await h.execute_update(w.UpdateWorkflow.add, "")
        raise AssertionError("expected rejection")
    except WorkflowUpdateFailedError as e:
        assert "empty item" in str(e.cause), repr(e.cause)
    try:
        await h.execute_update(w.UpdateWorkflow.fail)
        raise AssertionError("expected failure")
    except WorkflowUpdateFailedError as e:
        assert "on purpose" in str(e.cause), repr(e.cause)
    assert await h.execute_update(w.UpdateWorkflow.greet, "update") == "Hello, update!"
    # Wait for acceptance only, then for the result through the handle.
    u = await h.start_update(w.UpdateWorkflow.add, "b", wait_for_stage=WorkflowUpdateStage.ACCEPTED, id="add-b")
    assert await u.result() == 3
    # The same update id again gives the same result without running it twice.
    assert await h.execute_update(w.UpdateWorkflow.add, "b", id="add-b") == 3
    assert await h.get_update_handle("add-b").result() == 3
    await h.signal(w.UpdateWorkflow.finish)
    assert await h.result() == ["a", "Hello, update!", "b"]
    kinds = [e.event_type for e in (await h.fetch_history()).events]
    assert kinds.count(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED) == 4, kinds
    assert kinds.count(EventType.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED) == 4, kinds


async def t_update_with_start(c: Client):
    from temporalio.client import WithStartWorkflowOperation
    from temporalio.common import WorkflowIDConflictPolicy

    workflow_id = wid("uws")

    def op() -> WithStartWorkflowOperation:
        return WithStartWorkflowOperation(
            w.UpdateWorkflow.run,
            id=workflow_id,
            task_queue=TQ,
            id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
        )

    first = op()
    assert await c.execute_update_with_start_workflow(w.UpdateWorkflow.add, "x", start_workflow_operation=first) == 1
    h = await first.workflow_handle()
    # The workflow is running now: the same call just updates it.
    second = op()
    assert await c.execute_update_with_start_workflow(w.UpdateWorkflow.add, "y", start_workflow_operation=second) == 2
    assert (await second.workflow_handle()).result_run_id == h.result_run_id
    await h.signal(w.UpdateWorkflow.finish)
    assert await h.result() == ["x", "y"]


async def t_reset(c: Client):
    from temporalio.api.common.v1 import WorkflowExecution
    from temporalio.api.workflowservice.v1 import ResetWorkflowExecutionRequest

    h = await c.start_workflow(w.SignalQueryWorkflow.run, id=wid("reset"), task_queue=TQ)
    await h.signal(w.SignalQueryWorkflow.add, "a")
    await h.signal(w.SignalQueryWorkflow.add, "b")
    for _ in range(50):
        if await h.query(w.SignalQueryWorkflow.count) == 2:
            break
        await asyncio.sleep(0.1)
    events = [e async for e in h.fetch_history_events()]
    first_task_done = next(e.event_id for e in events if e.event_type == EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED)
    resp = await c.workflow_service.reset_workflow_execution(
        ResetWorkflowExecutionRequest(
            namespace="default",
            workflow_execution=WorkflowExecution(workflow_id=h.id, run_id=h.result_run_id),
            reason="e2e reset",
            workflow_task_finish_event_id=first_task_done,
            request_id=str(uuid.uuid4()),
        )
    )
    assert resp.run_id != h.result_run_id
    old = await c.get_workflow_handle(h.id, run_id=h.result_run_id).describe()
    assert old.status == WorkflowExecutionStatus.TERMINATED, old.status
    # The signals after the reset point are applied again on the new run.
    new = c.get_workflow_handle(h.id, run_id=resp.run_id)
    await new.signal(w.SignalQueryWorkflow.finish)
    assert await new.result() == ["a", "b"]


async def t_delete(c: Client):
    h = await c.start_workflow(w.HelloWorkflow.run, "delete", id=wid("delete"), task_queue=TQ)
    await h.result()
    from temporalio.api.common.v1 import WorkflowExecution
    from temporalio.api.workflowservice.v1 import DeleteWorkflowExecutionRequest

    await c.workflow_service.delete_workflow_execution(
        DeleteWorkflowExecutionRequest(namespace="default", workflow_execution=WorkflowExecution(workflow_id=h.id))
    )
    try:
        await h.describe()
        raise AssertionError("expected not found")
    except RPCError as e:
        assert "not found" in e.message.lower(), e.message


async def t_history_pages(c: Client):
    h = await c.start_workflow(w.ManyActivitiesWorkflow.run, 5, id=wid("pages"), task_queue=TQ)
    await h.result()
    full = [e.event_id async for e in h.fetch_history_events()]
    paged = [e.event_id async for e in h.fetch_history_events(page_size=2)]
    assert paged == full == list(range(1, len(full) + 1)), (paged, full)


async def t_schedule(c: Client):
    from datetime import datetime, timezone

    from temporalio.client import (
        Schedule,
        ScheduleActionStartWorkflow,
        ScheduleBackfill,
        ScheduleIntervalSpec,
        ScheduleOverlapPolicy,
        ScheduleSpec,
        ScheduleUpdate,
    )

    sid = wid("schedule")
    h = await c.create_schedule(
        sid,
        Schedule(
            action=ScheduleActionStartWorkflow(w.HelloWorkflow.run, "schedule", id=wid("scheduled"), task_queue=TQ),
            spec=ScheduleSpec(intervals=[ScheduleIntervalSpec(every=timedelta(seconds=1))]),
        ),
    )
    for _ in range(100):
        d = await h.describe()
        if d.info.num_actions >= 2 and d.info.recent_actions[0].action.workflow_id:
            break
        await asyncio.sleep(0.1)
    assert d.info.num_actions >= 2, d.info
    first = d.info.recent_actions[0].action
    r = await c.get_workflow_handle(first.workflow_id, run_id=first.first_execution_run_id).result()
    assert r == "Hello, schedule!", r
    await h.pause(note="hold")
    d = await h.describe()
    assert d.schedule.state.paused and d.schedule.state.note == "hold", d.schedule.state
    n = d.info.num_actions
    t0 = datetime(2024, 1, 1, tzinfo=timezone.utc)
    await h.backfill(
        ScheduleBackfill(start_at=t0, end_at=t0 + timedelta(seconds=2), overlap=ScheduleOverlapPolicy.ALLOW_ALL)
    )
    await h.trigger(overlap=ScheduleOverlapPolicy.ALLOW_ALL)
    for _ in range(50):
        if (await h.describe()).info.num_actions >= n + 4:
            break
        await asyncio.sleep(0.1)
    assert (await h.describe()).info.num_actions == n + 4

    def to_daily(inp):
        inp.description.schedule.spec = ScheduleSpec(cron_expressions=["0 12 * * *"])
        return ScheduleUpdate(schedule=inp.description.schedule)

    await h.update(to_daily)
    d = await h.describe()
    assert all(t.hour == 12 and t.minute == 0 for t in d.info.next_action_times), d.info.next_action_times
    ids = [e.id async for e in await c.list_schedules()]
    assert sid in ids, ids
    await h.delete()
    try:
        await h.describe()
        raise AssertionError("expected not found")
    except RPCError as e:
        assert "not found" in e.message, e.message


async def t_task_queue(c: Client):
    from temporalio.api.taskqueue.v1 import RateLimit, TaskQueue
    from temporalio.api.workflowservice.v1 import (
        DescribeTaskQueueRequest,
        ListTaskQueuePartitionsRequest,
        UpdateTaskQueueConfigRequest,
    )

    ws = c.workflow_service
    await c.execute_workflow(w.HelloWorkflow.run, "x", id=wid("tq"), task_queue=TQ)
    for tq_type in (1, 2):  # the running SDK worker polls both queues
        d = await ws.describe_task_queue(
            DescribeTaskQueueRequest(namespace="default", task_queue=TaskQueue(name=TQ), task_queue_type=tq_type)
        )
        assert [p.identity for p in d.pollers] == [c.identity], d
    d = await ws.describe_task_queue(
        DescribeTaskQueueRequest(namespace="default", task_queue=TaskQueue(name=TQ), api_mode=1, report_pollers=True)
    )
    assert all(t.pollers for t in d.versions_info[""].types_info.values()), d
    parts = await ws.list_task_queue_partitions(
        ListTaskQueuePartitionsRequest(namespace="default", task_queue=TaskQueue(name=TQ))
    )
    assert [p.key for p in parts.workflow_task_queue_partitions][:2] == [TQ, f"/_sys/{TQ}/1"], parts
    q = wid("tq-config")
    rl = UpdateTaskQueueConfigRequest.RateLimitUpdate(rate_limit=RateLimit(requests_per_second=5), reason="e2e")
    await ws.update_task_queue_config(
        UpdateTaskQueueConfigRequest(namespace="default", task_queue=q, task_queue_type=2, update_queue_rate_limit=rl)
    )
    d = await ws.describe_task_queue(
        DescribeTaskQueueRequest(
            namespace="default", task_queue=TaskQueue(name=q), task_queue_type=2, report_config=True
        )
    )
    assert d.config.queue_rate_limit.rate_limit.requests_per_second == 5, d
    assert d.effective_rate_limit.requests_per_second == 5, d


TESTS = [
    t_hello,
    t_activity_retry,
    t_activity_failure,
    t_signal_query,
    t_signal_with_start,
    t_timer,
    t_child,
    t_continue_as_new,
    t_cancel,
    t_cancel_activity,
    t_terminate,
    t_heartbeat,
    t_activity_timeout_retry,
    t_signal_external,
    t_workflow_failure,
    t_workflow_retry,
    t_already_started,
    t_many_activities,
    t_local_activity,
    t_describe_list,
    t_search_attributes,
    t_unknown_workflow,
    t_execution_timeout,
    t_update,
    t_update_with_start,
    t_reset,
    t_delete,
    t_history_pages,
    t_schedule,
    t_task_queue,
]


def worker(c: Client) -> Worker:
    return Worker(c, task_queue=TQ, workflows=w.ALL_WORKFLOWS, activities=w.ALL_ACTIVITIES)


async def run_tests(client: Client) -> int:
    failures = 0
    async with worker(client):
        for t in TESTS:
            t0 = time.time()
            try:
                await asyncio.wait_for(t(client), timeout=60)
                print(f"PASS  {t.__name__[2:]:<24} {time.time() - t0:5.1f}s", flush=True)
            except Exception:
                failures += 1
                print(f"FAIL  {t.__name__[2:]:<24} {time.time() - t0:5.1f}s", flush=True)
                traceback.print_exc()
    return failures


async def main_external(addr: str) -> int:
    client = await Client.connect(addr, namespace="default")
    failures = await run_tests(client)
    print(f"\n{len(TESTS) - failures}/{len(TESTS)} passed against {addr} (restart check skipped)")
    return 1 if failures else 0


async def main() -> int:
    if len(sys.argv) > 2 and sys.argv[1] == "--addr":
        return await main_external(sys.argv[2])
    binary = sys.argv[1] if len(sys.argv) > 1 else str(ROOT / "target" / "debug" / "rustify-temporal")
    tmp = Path(tempfile.mkdtemp(prefix="rustify-temporal-e2e-"))
    port = free_port()
    log = tmp / "server.log"
    server = Server(binary, port, str(tmp / "temporal.db"), log)
    server.start()
    failures = 0
    try:
        client = await Client.connect(f"127.0.0.1:{port}", namespace="default")
        failures += await run_tests(client)

        # Durability: a workflow waiting on a signal survives a server restart.
        t0 = time.time()
        try:
            i = wid("durable")
            h = await client.start_workflow(w.SignalQueryWorkflow.run, id=i, task_queue=TQ)
            async with worker(client):
                await h.signal(w.SignalQueryWorkflow.add, "before-restart")
                for _ in range(50):
                    if await h.query(w.SignalQueryWorkflow.count) == 1:
                        break
                    await asyncio.sleep(0.1)
            server.stop()
            server.start()
            client = await Client.connect(f"127.0.0.1:{port}", namespace="default")
            h = client.get_workflow_handle(i)
            async with worker(client):
                await h.signal(w.SignalQueryWorkflow.add, "after-restart")
                await h.signal(w.SignalQueryWorkflow.finish)
                r = await asyncio.wait_for(h.result(), timeout=30)
            assert r == ["before-restart", "after-restart"], r
            print(f"PASS  {'survives_restart':<24} {time.time() - t0:5.1f}s")
        except Exception:
            failures += 1
            print(f"FAIL  {'survives_restart':<24} {time.time() - t0:5.1f}s")
            traceback.print_exc()
    finally:
        server.stop()
    total = len(TESTS) + 1
    print(f"\n{total - failures}/{total} passed (server log: {log})")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
