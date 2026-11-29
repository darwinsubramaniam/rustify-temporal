"""Batch operation parity check: StartBatchOperation (every operation type, selection by query or
by executions, validation), StopBatchOperation, DescribeBatchOperation and ListBatchOperations,
driven with raw API calls and printed as JSON so the Go Temporal server and rustify-temporal can
be compared.

Batch jobs run in the background (on the Go server, as a system workflow on its per-namespace
worker), so each step waits for the job to finish, and visibility is asynchronous on the Go
server, so each step waits for its runs to be visible before selecting them. Every scenario has
a namespace of its own: only one batch job may run at a time per namespace.

Usage: python e2e/batch_parity.py HOST:PORT
"""

import asyncio
import json
import re
import sys
import time
import uuid
from datetime import timedelta

from google.protobuf.duration_pb2 import Duration
from google.protobuf.empty_pb2 import Empty
from google.protobuf.field_mask_pb2 import FieldMask
from temporalio.api.activity.v1 import ActivityOptions as ActivityOptionsMsg
from temporalio.api.batch.v1 import (
    BatchOperationCancelActivities,
    BatchOperationCancellation,
    BatchOperationDeleteActivities,
    BatchOperationDeletion,
    BatchOperationReset,
    BatchOperationResetActivities,
    BatchOperationSignal,
    BatchOperationTerminateActivities,
    BatchOperationTermination,
    BatchOperationUnpauseActivities,
    BatchOperationUpdateActivityOptions,
    BatchOperationUpdateWorkflowExecutionOptions,
)
from temporalio.api.command.v1 import Command, ScheduleActivityTaskCommandAttributes
from temporalio.api.common.v1 import (
    ActivityType,
    Execution,
    Payload,
    Payloads,
    Priority,
    ResetOptions,
    TimeSkippingConfig,
    WorkflowExecution,
    WorkflowType,
)
from temporalio.api.enums.v1 import (
    BatchOperationState,
    BatchOperationType,
    CommandType,
    EventType,
    ExecutionType,
    ResetType,
    WorkflowExecutionStatus,
)
from temporalio.api.taskqueue.v1 import TaskQueue
from temporalio.api.workflow.v1 import PostResetOperation, WorkflowExecutionOptions
from temporalio.api.workflowservice.v1 import (
    CountWorkflowExecutionsRequest,
    DeprecateNamespaceRequest,
    DescribeBatchOperationRequest,
    DescribeNamespaceRequest,
    DescribeWorkflowExecutionRequest,
    GetWorkflowExecutionHistoryRequest,
    ListBatchOperationsRequest,
    ListWorkflowExecutionsRequest,
    PollWorkflowTaskQueueRequest,
    RegisterNamespaceRequest,
    RequestCancelWorkflowExecutionRequest,
    RespondWorkflowTaskCompletedRequest,
    StartBatchOperationRequest,
    StartWorkflowExecutionRequest,
    StopBatchOperationRequest,
    TerminateWorkflowExecutionRequest,
)
from temporalio.api.workflowservice.v1 import (
    SignalWorkflowExecutionRequest as SignalReq,
)
from temporalio.client import Client
from temporalio.service import RPCError


def secs(s: float) -> Duration:
    d = Duration()
    d.FromTimedelta(timedelta(seconds=s))
    return d


UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


def norm(msg: str) -> str:
    """Go's protobuf text varies per build: a non-breaking space after 'proto:', double spaces.
    Run ids and the hashes of masked internal errors differ between the servers."""
    msg = msg.replace("\u00a0", " ")
    msg = re.sub(r" {2,}", " ", msg)
    msg = UUID.sub("<uuid>", msg)
    return re.sub(r"please retry \([0-9a-f]{8}\)", "please retry (<hash>)", msg)


def err(e: RPCError) -> list:
    return [e.status.name, norm(e.message)]


def short(enum_type, v: int) -> str:
    return enum_type.Name(v)


def payload(s: str) -> Payloads:
    return Payloads(payloads=[Payload(metadata={"encoding": b"json/plain"}, data=json.dumps(s).encode())])


def decode(p: Payload):
    """A JSON payload, with run ids hidden."""
    return json.loads(UUID.sub("<uuid>", p.data.decode(errors="replace")))


class Ns:
    """A fresh namespace with helpers for its runs."""

    def __init__(self, client: Client, name: str):
        self.ws = client.workflow_service
        self.name = f"batch-{name}-{uuid.uuid4().hex[:6]}"

    async def ready(self) -> "Ns":
        await self.ws.register_namespace(
            RegisterNamespaceRequest(namespace=self.name, workflow_execution_retention_period=secs(24 * 3600))
        )
        for _ in range(120):
            try:
                await self.ws.describe_namespace(DescribeNamespaceRequest(namespace=self.name))
                await self.ws.count_workflow_executions(CountWorkflowExecutionsRequest(namespace=self.name))
                await self.ws.start_workflow_execution(
                    StartWorkflowExecutionRequest(
                        namespace=self.name,
                        workflow_id="probe",
                        workflow_type=WorkflowType(name="Probe"),
                        task_queue=TaskQueue(name="probe"),
                        request_id=str(uuid.uuid4()),
                    )
                )
                break
            except RPCError:
                await asyncio.sleep(0.5)
        # The Go server starts the namespace's batch worker a little after the namespace exists.
        await asyncio.sleep(3)
        return self

    async def start(self, wid: str, wtype: str, tq: str = "tq") -> str:
        r = await self.ws.start_workflow_execution(
            StartWorkflowExecutionRequest(
                namespace=self.name,
                workflow_id=wid,
                workflow_type=WorkflowType(name=wtype),
                task_queue=TaskQueue(name=tq),
                request_id=str(uuid.uuid4()),
                workflow_task_timeout=secs(10),
            )
        )
        return r.run_id

    async def complete_task(self, tq: str, commands=()) -> None:
        t = await self.ws.poll_workflow_task_queue(
            PollWorkflowTaskQueueRequest(namespace=self.name, task_queue=TaskQueue(name=tq), identity="parity"),
            timeout=timedelta(seconds=20),
        )
        await self.ws.respond_workflow_task_completed(
            RespondWorkflowTaskCompletedRequest(
                namespace=self.name, task_token=t.task_token, commands=list(commands), identity="parity"
            )
        )

    async def terminate(self, wid: str) -> None:
        await self.ws.terminate_workflow_execution(
            TerminateWorkflowExecutionRequest(
                namespace=self.name, workflow_execution=WorkflowExecution(workflow_id=wid), reason="setup"
            )
        )

    async def count(self, query: str) -> int:
        for _ in range(40):
            try:
                r = await self.ws.count_workflow_executions(
                    CountWorkflowExecutionsRequest(namespace=self.name, query=query)
                )
                return r.count
            except RPCError as e:
                if e.status.name != "RESOURCE_EXHAUSTED":
                    raise
                await asyncio.sleep(0.5)
        raise RuntimeError("count kept being rate limited")

    async def visible(self, query: str, n: int) -> None:
        """Wait until the query matches n runs (the Go server's visibility is asynchronous)."""
        for _ in range(100):
            if await self.count(query) == n:
                return
            await asyncio.sleep(0.2)
        raise RuntimeError(f"{query!r} never matched {n} runs")

    async def status(self, wid: str, rid: str = "") -> str:
        try:
            d = await self.ws.describe_workflow_execution(
                DescribeWorkflowExecutionRequest(
                    namespace=self.name, execution=WorkflowExecution(workflow_id=wid, run_id=rid)
                )
            )
        except RPCError as e:
            return e.status.name
        return short(WorkflowExecutionStatus, d.workflow_execution_info.status)

    async def events(self, wid: str, rid: str = ""):
        h = await self.ws.get_workflow_execution_history(
            GetWorkflowExecutionHistoryRequest(
                namespace=self.name, execution=WorkflowExecution(workflow_id=wid, run_id=rid)
            )
        )
        return list(h.history.events)

    async def event_types(self, wid: str, rid: str = "") -> list:
        return [short(EventType, e.event_type).removeprefix("EVENT_TYPE_") for e in await self.events(wid, rid)]

    async def batch(self, retry_limit: bool = True, **kw):
        """StartBatchOperation: "OK" or the error.

        The Go server checks the concurrent-job limit with a visibility count of running batch
        jobs, and its visibility lags: a start right after an earlier job finished can be
        refused. Unless the step tests the limit itself (retry_limit=False), a start refused for
        that reason is retried for up to 30 s, on both servers alike."""
        kw.setdefault("namespace", self.name)
        deadline = time.time() + 30
        while True:
            try:
                await self.ws.start_batch_operation(StartBatchOperationRequest(**kw))
                return "OK"
            except RPCError as e:
                busy = (
                    e.status.name == "RESOURCE_EXHAUSTED" and "Max concurrent batch operations is reached" in e.message
                )
                if not (retry_limit and busy and time.time() < deadline):
                    return err(e)
            await asyncio.sleep(0.5)

    async def describe(self, job: str):
        try:
            return await self.ws.describe_batch_operation(
                DescribeBatchOperationRequest(namespace=self.name, job_id=job)
            )
        except RPCError as e:
            return err(e)

    async def wait(self, job: str, timeout: float = 90):
        """Wait for a job to finish; its description."""
        deadline = time.time() + timeout
        while True:
            d = await self.describe(job)
            if isinstance(d, list) or d.state != BatchOperationState.BATCH_OPERATION_STATE_RUNNING:
                return d
            if time.time() > deadline:
                return d
            await asyncio.sleep(0.3)

    async def stop(self, job: str, reason: str = "stop it", **kw):
        kw.setdefault("namespace", self.name)
        try:
            await self.ws.stop_batch_operation(StopBatchOperationRequest(job_id=job, reason=reason, **kw))
            return "OK"
        except RPCError as e:
            return err(e)


def view(d) -> dict:
    """What DescribeBatchOperation says, without times."""
    if isinstance(d, list):
        return {"error": d}
    return {
        "type": short(BatchOperationType, d.operation_type),
        "job": d.job_id,
        "state": short(BatchOperationState, d.state),
        "counts": [d.total_operation_count, d.complete_operation_count, d.failure_operation_count],
        "identity": d.identity,
        "reason": d.reason,
        "query": d.query,
        "executions": [[short(ExecutionType, e.type), e.business_id, e.run_id] for e in d.executions],
        "has start/close": [d.HasField("start_time"), d.HasField("close_time")],
    }


async def job_run(ns: Ns, job: str) -> dict:
    """The job's system workflow: type, queue, memo, search attributes and history."""
    d = await ns.ws.describe_workflow_execution(
        DescribeWorkflowExecutionRequest(namespace=ns.name, execution=WorkflowExecution(workflow_id=job))
    )
    i = d.workflow_execution_info
    evs = await ns.events(job)
    out = {
        "type": i.type.name,
        "task queue": d.execution_config.task_queue.name,
        "status": short(WorkflowExecutionStatus, i.status),
        "memo": {k: decode(v) for k, v in sorted(i.memo.fields.items())},
        "search attributes": {
            k: decode(v)
            for k, v in sorted(i.search_attributes.indexed_fields.items())
            if k in ("BatcherUser", "TemporalNamespaceDivision")
        },
        "events": [short(EventType, e.event_type).removeprefix("EVENT_TYPE_") for e in evs],
    }
    for e in evs:
        if e.event_type == EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:
            a = e.activity_task_scheduled_event_attributes
            out["activity"] = {
                "id": a.activity_id,
                "type": a.activity_type.name,
                "queue": a.task_queue.name,
                "timeouts": [
                    a.schedule_to_start_timeout.seconds,
                    a.start_to_close_timeout.seconds,
                    a.heartbeat_timeout.seconds,
                ],
                "retry": [
                    a.retry_policy.initial_interval.seconds,
                    a.retry_policy.backoff_coefficient,
                    a.retry_policy.maximum_interval.seconds,
                ],
            }
        if e.event_type == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED:
            out["result"] = decode(e.workflow_execution_completed_event_attributes.result.payloads[0])
        if e.event_type == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED:
            f = e.workflow_execution_failed_event_attributes.failure
            out["failure"] = {
                "message": f.message,
                "cause": norm(f.cause.message),
                "cause type": f.cause.application_failure_info.type,
                "non retryable": f.cause.application_failure_info.non_retryable,
            }
        if e.event_type == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED:
            a = e.workflow_execution_terminated_event_attributes
            out["terminated"] = [a.reason, a.identity]
    return out


async def statuses(ns: Ns, wids) -> dict:
    return {w: await ns.status(w) for w in wids}


async def count_terminated(ns: Ns, wids) -> int:
    return sum([await ns.status(w) == "WORKFLOW_EXECUTION_STATUS_TERMINATED" for w in wids])


# ---------------- scenarios ----------------


async def s_validation(c):
    ns = await Ns(c, "valid").ready()
    term = BatchOperationTermination(identity="me")
    q = "WorkflowType='X'"
    wf = lambda wid: Execution(type=ExecutionType.EXECUTION_TYPE_WORKFLOW, business_id=wid)
    cases = {
        "no operation": {"job_id": "j", "reason": "r", "visibility_query": q},
        "no reason": {"job_id": "j", "visibility_query": q, "termination_operation": term},
        "no selector": {"job_id": "j", "reason": "r", "termination_operation": term},
        "no job id": {"reason": "r", "visibility_query": q, "termination_operation": term},
        "query and executions": {
            "job_id": "j",
            "reason": "r",
            "visibility_query": q,
            "executions": [WorkflowExecution(workflow_id="a")],
            "termination_operation": term,
        },
        "executions and target executions": {
            "job_id": "j",
            "reason": "r",
            "executions": [WorkflowExecution(workflow_id="a")],
            "target_executions": [wf("a")],
            "termination_operation": term,
        },
        "target of activity type": {
            "job_id": "j",
            "reason": "r",
            "target_executions": [wf("a"), Execution(type=ExecutionType.EXECUTION_TYPE_ACTIVITY, business_id="b")],
            "termination_operation": term,
        },
        "target of no type": {
            "job_id": "j",
            "reason": "r",
            "target_executions": [Execution(business_id="b")],
            "signal_operation": BatchOperationSignal(signal="s"),
        },
        "target of unknown type": {
            "job_id": "j",
            "reason": "r",
            "target_executions": [Execution(type=9, business_id="b")],
            "deletion_operation": BatchOperationDeletion(),
        },
        "signal without name": {
            "job_id": "j",
            "reason": "r",
            "visibility_query": q,
            "signal_operation": BatchOperationSignal(),
        },
        "options without options": {
            "job_id": "j",
            "reason": "r",
            "visibility_query": q,
            "update_workflow_options_operation": BatchOperationUpdateWorkflowExecutionOptions(
                update_mask=FieldMask(paths=["priority"])
            ),
        },
        "options without mask": {
            "job_id": "j",
            "reason": "r",
            "visibility_query": q,
            "update_workflow_options_operation": BatchOperationUpdateWorkflowExecutionOptions(
                workflow_execution_options=WorkflowExecutionOptions()
            ),
        },
        "options with time skipping": {
            "job_id": "j",
            "reason": "r",
            "visibility_query": q,
            "update_workflow_options_operation": BatchOperationUpdateWorkflowExecutionOptions(
                workflow_execution_options=WorkflowExecutionOptions(time_skipping_config=TimeSkippingConfig()),
                update_mask=FieldMask(paths=["timeSkippingConfig"]),
            ),
        },
        "reset without target": {
            "job_id": "j",
            "reason": "r",
            "visibility_query": q,
            "reset_operation": BatchOperationReset(options=ResetOptions()),
        },
        "reset without type": {
            "job_id": "j",
            "reason": "r",
            "visibility_query": q,
            "reset_operation": BatchOperationReset(),
        },
        "reset of unknown type": {
            "job_id": "j",
            "reason": "r",
            "visibility_query": q,
            "reset_operation": BatchOperationReset(reset_type=7),
        },
        "reset with time skipping": {
            "job_id": "j",
            "reason": "r",
            "visibility_query": q,
            "reset_operation": BatchOperationReset(
                options=ResetOptions(first_workflow_task=Empty()),
                post_reset_operations=[
                    PostResetOperation(
                        update_workflow_options=PostResetOperation.UpdateWorkflowOptions(
                            workflow_execution_options=WorkflowExecutionOptions(
                                time_skipping_config=TimeSkippingConfig()
                            ),
                            update_mask=FieldMask(paths=["timeSkippingConfig"]),
                        )
                    )
                ],
            ),
        },
        "unpause without filter": {
            "job_id": "j",
            "reason": "r",
            "visibility_query": q,
            "unpause_activities_operation": BatchOperationUnpauseActivities(),
        },
        "unpause of empty type": {
            "job_id": "j",
            "reason": "r",
            "visibility_query": q,
            "unpause_activities_operation": BatchOperationUnpauseActivities(type=""),
        },
        "unpause match all false": {
            "job_id": "j",
            "reason": "r",
            "visibility_query": q,
            "unpause_activities_operation": BatchOperationUnpauseActivities(match_all=False),
        },
        "reset activities without filter": {
            "job_id": "j",
            "reason": "r",
            "visibility_query": q,
            "reset_activities_operation": BatchOperationResetActivities(),
        },
        "reset activities of empty type": {
            "job_id": "j",
            "reason": "r",
            "visibility_query": q,
            "reset_activities_operation": BatchOperationResetActivities(type=""),
        },
        "activity options and restore": {
            "job_id": "j",
            "reason": "r",
            "visibility_query": q,
            "update_activity_options_operation": BatchOperationUpdateActivityOptions(
                match_all=True, restore_original=True, activity_options=ActivityOptionsMsg()
            ),
        },
        "activity options nor restore": {
            "job_id": "j",
            "reason": "r",
            "visibility_query": q,
            "update_activity_options_operation": BatchOperationUpdateActivityOptions(match_all=True),
        },
        "activity options of empty type": {
            "job_id": "j",
            "reason": "r",
            "visibility_query": q,
            "update_activity_options_operation": BatchOperationUpdateActivityOptions(type="", restore_original=True),
        },
        "terminate activities": {
            "job_id": "j",
            "reason": "r",
            "visibility_query": q,
            "terminate_activities_operation": BatchOperationTerminateActivities(),
        },
        "cancel activities": {
            "job_id": "j",
            "reason": "r",
            "visibility_query": q,
            "cancel_activities_operation": BatchOperationCancelActivities(),
        },
        "delete activities": {
            "job_id": "j",
            "reason": "r",
            "visibility_query": q,
            "delete_activities_operation": BatchOperationDeleteActivities(),
        },
        "query syntax: ()": {"job_id": "j", "reason": "r", "visibility_query": "()", "termination_operation": term},
        "query syntax: dangling": {
            "job_id": "j",
            "reason": "r",
            "visibility_query": "WorkflowType = ",
            "termination_operation": term,
        },
        "query syntax: quote": {
            "job_id": "j",
            "reason": "r",
            "visibility_query": "WorkflowType = 'x",
            "termination_operation": term,
        },
        "query syntax: order by": {
            "job_id": "j",
            "reason": "r",
            "visibility_query": "order by StartTime",
            "termination_operation": term,
        },
        "unknown namespace": {
            "namespace": "no-such-namespace",
            "job_id": "j",
            "reason": "r",
            "visibility_query": q,
            "termination_operation": term,
        },
        "no namespace": {
            "namespace": "",
            "job_id": "j",
            "reason": "r",
            "visibility_query": q,
            "termination_operation": term,
        },
        "no namespace nor job": {"namespace": "", "reason": "r", "visibility_query": q, "termination_operation": term},
    }
    out = {}
    for name, kw in cases.items():
        out[f"start: {name}"] = await ns.batch(**kw)
    out["stop: no job id"] = await ns.stop("")
    out["stop: no namespace"] = await ns.stop("j", namespace="")
    out["stop: no reason"] = await ns.stop("j", reason="")
    out["stop: unknown namespace"] = await ns.stop("j", namespace="no-such-namespace")
    out["stop: unknown job"] = await ns.stop("nope")
    out["stop: a workflow"] = await ns.stop("probe")
    for name, ns_name, job in [
        ("no job id", ns.name, ""),
        ("no namespace", "", "j"),
        ("unknown namespace", "no-such-namespace", "j"),
        ("unknown job", ns.name, "nope"),
        ("a workflow", ns.name, "probe"),
    ]:
        try:
            await ns.ws.describe_batch_operation(DescribeBatchOperationRequest(namespace=ns_name, job_id=job))
            out[f"describe: {name}"] = "OK"
        except RPCError as e:
            out[f"describe: {name}"] = err(e)
    for name, ns_name, token in [
        ("no namespace", "", b""),
        ("unknown namespace", "no-such-namespace", b""),
        ("bad token", ns.name, b"junk"),
    ]:
        try:
            r = await ns.ws.list_batch_operations(ListBatchOperationsRequest(namespace=ns_name, next_page_token=token))
            out[f"list: {name}"] = [o.job_id for o in r.operation_info]
        except RPCError as e:
            out[f"list: {name}"] = err(e)
    return out


async def s_terminate_by_query(c):
    ns = await Ns(c, "term").ready()
    for i in range(4):
        await ns.start(f"a{i}", "A")
    await ns.start("b0", "B")
    await ns.start("a-closed", "A")
    await ns.terminate("a-closed")
    await ns.visible("WorkflowType='A'", 5)
    out = {}
    out["start"] = await ns.batch(
        job_id="job",
        reason="clean up",
        visibility_query="WorkflowType='A'",
        termination_operation=BatchOperationTermination(identity="batcher", details=payload("bye")),
    )
    out["describe"] = view(await ns.wait("job"))
    out["runs"] = await statuses(ns, ["a0", "a1", "a2", "a3", "b0", "a-closed", "probe"])
    last = (await ns.events("a0"))[-1].workflow_execution_terminated_event_attributes
    out["terminated event"] = [last.reason, last.identity, decode(last.details.payloads[0])]
    out["job run"] = await job_run(ns, "job")
    lw = await ns.ws.list_workflow_executions(ListWorkflowExecutionsRequest(namespace=ns.name))
    out["plain list hides the job"] = sorted(e.execution.workflow_id for e in lw.executions)
    out["count of batch jobs"] = await ns.count("TemporalNamespaceDivision = 'TemporalBatcher'")
    lb = await ns.ws.list_batch_operations(ListBatchOperationsRequest(namespace=ns.name))
    out["list"] = [
        [o.job_id, short(BatchOperationState, o.state), short(BatchOperationType, o.operation_type)]
        for o in lb.operation_info
    ]
    out["same job id again"] = await ns.batch(
        job_id="job", reason="r", visibility_query="WorkflowType='A'", termination_operation=BatchOperationTermination()
    )
    out["job id of a running workflow"] = await ns.batch(
        job_id="b0", reason="r", visibility_query="WorkflowType='A'", termination_operation=BatchOperationTermination()
    )
    out["stop a finished job"] = await ns.stop("job")
    return out


async def s_signal_executions(c):
    ns = await Ns(c, "signal").ready()
    r0 = await ns.start("s0", "S")
    await ns.start("s1", "S")
    await ns.start("s-closed", "S")
    await ns.terminate("s-closed")
    out = {}
    out["start"] = await ns.batch(
        job_id="job",
        reason="poke",
        executions=[
            WorkflowExecution(workflow_id="s0", run_id=r0),
            WorkflowExecution(workflow_id="s1"),
            WorkflowExecution(workflow_id="s-closed"),
            WorkflowExecution(workflow_id="missing"),
        ],
        max_operations_per_second=100,
        signal_operation=BatchOperationSignal(signal="go", input=payload("hi"), identity="sig"),
    )
    d = await ns.wait("job")
    v = view(d)
    v["executions"] = [[t, b, "run id" if r else ""] for t, b, r in v["executions"]]
    out["describe"] = v
    for wid, rid in [("s0", r0), ("s1", "")]:
        e = (await ns.events(wid))[-1]
        a = e.workflow_execution_signaled_event_attributes
        rid = rid or (await ns.events(wid))[0].workflow_execution_started_event_attributes.original_execution_run_id
        out[f"{wid} signal"] = [
            short(EventType, e.event_type),
            a.signal_name,
            decode(a.input.payloads[0]),
            a.identity,
            a.request_id == str(uuid.uuid5(uuid.UUID(int=0), f"job:signal:{wid}:{r0 if wid == 's0' else ''}:go")),
        ]
    out["job run"] = await job_run(ns, "job")
    return out


async def s_cancel_targets(c):
    ns = await Ns(c, "cancel").ready()
    await ns.start("c0", "C")
    await ns.start("c1", "C")
    out = {}
    out["start"] = await ns.batch(
        job_id="job",
        reason="please stop",
        target_executions=[
            Execution(type=ExecutionType.EXECUTION_TYPE_WORKFLOW, business_id="c0"),
            Execution(type=ExecutionType.EXECUTION_TYPE_WORKFLOW, business_id="c1"),
            Execution(type=ExecutionType.EXECUTION_TYPE_WORKFLOW, business_id="c1", run_id="bad-run-id"),
        ],
        cancellation_operation=BatchOperationCancellation(identity="canceller"),
    )
    out["describe"] = view(await ns.wait("job"))
    for wid in ("c0", "c1"):
        evs = await ns.events(wid)
        a = [e for e in evs if e.event_type == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED]
        out[f"{wid} cancel requested"] = [
            [
                x.workflow_execution_cancel_requested_event_attributes.cause,
                x.workflow_execution_cancel_requested_event_attributes.identity,
            ]
            for x in a
        ]
    return out


async def s_delete_by_query(c):
    ns = await Ns(c, "delete").ready()
    await ns.start("d0", "D")
    await ns.start("d1", "D")
    await ns.terminate("d1")
    await ns.start("e0", "E")
    await ns.visible("WorkflowType='D'", 2)
    out = {}
    out["start"] = await ns.batch(
        job_id="job", reason="gone", visibility_query="WorkflowType='D'", deletion_operation=BatchOperationDeletion()
    )
    out["describe"] = view(await ns.wait("job"))
    # The Go server removes closed runs about 30 s after DeleteWorkflowExecution.
    for _ in range(120):
        if await ns.status("d1") == "NOT_FOUND":
            break
        await asyncio.sleep(0.5)
    out["runs"] = await statuses(ns, ["d0", "d1", "e0"])
    return out


async def s_reset(c):
    ns = await Ns(c, "reset").ready()
    # Runs with two completed workflow tasks, and one whose first task never ran.
    for wid in ("r0", "r1"):
        await ns.start(wid, "R", tq=f"tq-{wid}")
        await ns.complete_task(f"tq-{wid}")
        await ns.ws.signal_workflow_execution(
            SignalReq(namespace=ns.name, workflow_execution=WorkflowExecution(workflow_id=wid), signal_name="s")
        )
        await ns.complete_task(f"tq-{wid}")
    await ns.start("r-new", "R", tq="tq-new")
    await ns.visible("WorkflowType='R'", 3)
    out = {}
    jobs = [
        ("first", BatchOperationReset(options=ResetOptions(first_workflow_task=Empty()), identity="resetter")),
        ("last", BatchOperationReset(options=ResetOptions(last_workflow_task=Empty()))),
        ("legacy first", BatchOperationReset(reset_type=ResetType.RESET_TYPE_FIRST_WORKFLOW_TASK)),
        ("task id 999", BatchOperationReset(options=ResetOptions(workflow_task_id=999))),
        ("build id", BatchOperationReset(options=ResetOptions(build_id="nope"))),
    ]
    for name, op in jobs:
        job = "job-" + name.replace(" ", "-")
        out[f"{name}: start"] = await ns.batch(
            job_id=job,
            reason=f"reset {name}",
            # After the first reset each workflow also has a closed run, which a reset would
            # bring back too (in whichever order the resets land): only current runs.
            visibility_query="WorkflowType='R'"
            if name == "first"
            else "WorkflowType='R' AND WorkflowId != 'r-new' AND ExecutionStatus = 'Running'",
            reset_operation=op,
        )
        out[f"{name}: describe"] = view(await ns.wait(job))
        for wid in ("r0", "r-new"):
            out[f"{name}: {wid}"] = await ns.event_types(wid)
        await ns.visible("WorkflowType='R' AND ExecutionStatus='Running'", 3)
    return out


async def s_update_options(c):
    ns = await Ns(c, "options").ready()
    await ns.start("o0", "O")
    await ns.start("o1", "O")
    await ns.visible("WorkflowType='O'", 2)
    out = {}
    out["start"] = await ns.batch(
        job_id="job",
        reason="prioritise",
        visibility_query="WorkflowType='O'",
        update_workflow_options_operation=BatchOperationUpdateWorkflowExecutionOptions(
            workflow_execution_options=WorkflowExecutionOptions(priority=Priority(priority_key=3)),
            update_mask=FieldMask(paths=["priority.priority_key"]),
            identity="opts",
        ),
    )
    out["describe"] = view(await ns.wait("job"))
    for wid in ("o0", "o1"):
        d = await ns.ws.describe_workflow_execution(
            DescribeWorkflowExecutionRequest(namespace=ns.name, execution=WorkflowExecution(workflow_id=wid))
        )
        out[f"{wid} priority"] = d.workflow_execution_info.priority.priority_key
    out["camelCase mask"] = await ns.batch(
        job_id="job-camel",
        reason="camel",
        visibility_query="WorkflowType='O'",
        update_workflow_options_operation=BatchOperationUpdateWorkflowExecutionOptions(
            workflow_execution_options=WorkflowExecutionOptions(priority=Priority(priority_key=2)),
            update_mask=FieldMask(paths=["priority.priorityKey"]),
        ),
    )
    out["bad mask: start"] = await ns.batch(
        job_id="job-bad",
        reason="bad mask",
        visibility_query="WorkflowType='O'",
        update_workflow_options_operation=BatchOperationUpdateWorkflowExecutionOptions(
            workflow_execution_options=WorkflowExecutionOptions(), update_mask=FieldMask(paths=["nope"])
        ),
    )
    out["bad mask: describe"] = view(await ns.wait("job-bad"))
    return out


async def s_activity_ops(c):
    ns = await Ns(c, "acts").ready()
    # One run with a pending activity of type "act", one without activities.
    await ns.start("p0", "P", tq="tq-p0")
    await ns.complete_task(
        "tq-p0",
        [
            Command(
                command_type=CommandType.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
                schedule_activity_task_command_attributes=ScheduleActivityTaskCommandAttributes(
                    activity_id="a1",
                    activity_type=ActivityType(name="act"),
                    task_queue=TaskQueue(name="acts"),
                    start_to_close_timeout=secs(60),
                ),
            )
        ],
    )
    await ns.start("p1", "P")
    await ns.visible("WorkflowType='P'", 2)
    out = {}
    jobs = [
        (
            "unpause all",
            {"unpause_activities_operation": BatchOperationUnpauseActivities(match_all=True, identity="u")},
        ),
        ("unpause type", {"unpause_activities_operation": BatchOperationUnpauseActivities(type="act")}),
        ("reset all", {"reset_activities_operation": BatchOperationResetActivities(match_all=True)}),
        ("reset type", {"reset_activities_operation": BatchOperationResetActivities(type="other")}),
        (
            "restore options",
            {
                "update_activity_options_operation": BatchOperationUpdateActivityOptions(
                    match_all=True, restore_original=True
                )
            },
        ),
    ]
    for name, op in jobs:
        job = "job-" + name.replace(" ", "-")
        out[f"{name}: start"] = await ns.batch(job_id=job, reason=name, visibility_query="WorkflowType='P'", **op)
        out[f"{name}: describe"] = view(await ns.wait(job))
    out["unpause by executions: start"] = await ns.batch(
        job_id="job-unpause-execs",
        reason="by executions",
        executions=[WorkflowExecution(workflow_id="p0"), WorkflowExecution(workflow_id="missing")],
        unpause_activities_operation=BatchOperationUnpauseActivities(type="act"),
    )
    out["unpause by executions: describe"] = view(await ns.wait("job-unpause-execs"))
    # A completed workflow named without a run id: its current run is closed.
    await ns.start("p-done", "PD")
    await ns.terminate("p-done")
    for name, op in [
        ("unpause", {"unpause_activities_operation": BatchOperationUnpauseActivities(match_all=True)}),
        ("reset", {"reset_activities_operation": BatchOperationResetActivities(match_all=True)}),
        (
            "options",
            {
                "update_activity_options_operation": BatchOperationUpdateActivityOptions(
                    match_all=True, restore_original=True
                )
            },
        ),
    ]:
        job = f"job-closed-{name}"
        out[f"{name} on a closed workflow: start"] = await ns.batch(
            job_id=job,
            reason="closed",
            executions=[WorkflowExecution(workflow_id="p-done"), WorkflowExecution(workflow_id="p0")],
            **op,
        )
        out[f"{name} on a closed workflow: describe"] = view(await ns.wait(job))
    lb = await ns.ws.list_batch_operations(ListBatchOperationsRequest(namespace=ns.name))
    out["list"] = sorted(
        [o.job_id, short(BatchOperationState, o.state), short(BatchOperationType, o.operation_type)]
        for o in lb.operation_info
    )
    return out


async def s_bad_query_fails_job(c):
    ns = await Ns(c, "badq").ready()
    out = {}
    for name, q in [("unknown attribute", "Foo = 'x'"), ("bad status", "ExecutionStatus = 'Nope'")]:
        job = "job-" + name.replace(" ", "-")
        out[f"{name}: start"] = await ns.batch(
            job_id=job, reason="r", visibility_query=q, signal_operation=BatchOperationSignal(signal="s")
        )
        out[f"{name}: describe"] = view(await ns.wait(job))
        run = await job_run(ns, job)
        out[f"{name}: job run"] = {k: run.get(k) for k in ("status", "events", "failure")}
    out["empty selection: start"] = await ns.batch(
        job_id="job-empty",
        reason="r",
        visibility_query="WorkflowType='Nothing'",
        signal_operation=BatchOperationSignal(signal="s"),
    )
    out["empty selection: describe"] = view(await ns.wait("job-empty"))
    out["empty selection: job run"] = await job_run(ns, "job-empty")
    return out


async def s_limits_and_stop(c):
    ns = await Ns(c, "stop").ready()
    n = 30
    for i in range(n):
        await ns.start(f"w{i}", "W")
    await ns.visible("WorkflowType='W'", n)
    out = {}
    t0 = time.time()
    out["slow job"] = await ns.batch(
        job_id="slow",
        reason="slowly",
        visibility_query="WorkflowType='W'",
        max_operations_per_second=1,
        termination_operation=BatchOperationTermination(identity="slowpoke"),
    )
    await asyncio.sleep(1.5)
    out["second job while one runs"] = await ns.batch(
        retry_limit=False,
        job_id="second",
        reason="r",
        visibility_query="WorkflowType='W'",
        termination_operation=BatchOperationTermination(),
    )
    await asyncio.sleep(max(0, t0 + 4 - time.time()))
    out["describe while running"] = view(await ns.describe("slow"))
    out["stop"] = await ns.stop("slow", reason="enough", identity="stopper")
    out["describe after stop"] = view(await ns.describe("slow"))
    run = await job_run(ns, "slow")
    out["job run after stop"] = {k: run.get(k) for k in ("status", "terminated")}
    out["stop again"] = await ns.stop("slow")
    await asyncio.sleep(14)
    terminated = await count_terminated(ns, [f"w{i}" for i in range(n)])
    out["some but not all runs terminated"] = 0 < terminated < n
    out["new job after stop"] = await ns.batch(
        job_id="after",
        reason="r",
        visibility_query="WorkflowType='W' AND ExecutionStatus='Running'",
        max_operations_per_second=2,
        signal_operation=BatchOperationSignal(signal="s"),
    )
    t1 = time.time()
    d = await ns.wait("after")
    # How many runs were left depends on how soon the stopped job noticed (on the Go server, at
    # its next heartbeat): only check the new job went over all of them.
    out["new job"] = {k: v for k, v in view(d).items() if k != "counts"}
    out["new job covered every running run"] = d.total_operation_count == n - terminated == d.complete_operation_count
    # 2 per second after a burst of 2: the remaining runs take a while.
    out["rate limited"] = time.time() - t1 >= (n - terminated - 2) / 2 - 1
    pages, token = [], b""
    for _ in range(5):
        r = await ns.ws.list_batch_operations(
            ListBatchOperationsRequest(namespace=ns.name, page_size=1, next_page_token=token)
        )
        pages.append([[o.job_id, short(BatchOperationState, o.state)] for o in r.operation_info])
        token = r.next_page_token
        if not token:
            break
    out["list pages of 1"] = pages
    return out


async def s_deprecated_namespace(c):
    ns = await Ns(c, "deprecated").ready()
    await ns.start("x0", "X")
    await ns.visible("WorkflowType='X'", 1)
    await ns.ws.deprecate_namespace(DeprecateNamespaceRequest(namespace=ns.name))
    await asyncio.sleep(12)  # the Go server's namespace cache
    out = {}
    out["start"] = await ns.batch(
        job_id="job", reason="r", visibility_query="WorkflowType='X'", termination_operation=BatchOperationTermination()
    )
    if out["start"] == "OK":
        out["describe"] = view(await ns.wait("job"))
        out["runs"] = await statuses(ns, ["x0"])
    return out


async def s_cancel_job(c):
    """RequestCancelWorkflowExecution on a job's workflow cancels the job."""
    ns = await Ns(c, "canceljob").ready()
    n = 30
    for i in range(n):
        await ns.start(f"k{i}", "K")
    await ns.visible("WorkflowType='K'", n)
    out = {}
    out["start"] = await ns.batch(
        job_id="job",
        reason="slowly",
        visibility_query="WorkflowType='K'",
        max_operations_per_second=1,
        termination_operation=BatchOperationTermination(),
    )
    await asyncio.sleep(4)
    await ns.ws.request_cancel_workflow_execution(
        RequestCancelWorkflowExecutionRequest(
            namespace=ns.name, workflow_execution=WorkflowExecution(workflow_id="job"), reason="cancel the job"
        )
    )
    out["describe"] = view(await ns.wait("job"))
    run = await job_run(ns, "job")
    out["job run"] = {k: run.get(k) for k in ("status", "events")}
    await asyncio.sleep(14)
    terminated = await count_terminated(ns, [f"k{i}" for i in range(n)])
    out["some but not all runs terminated"] = 0 < terminated < n
    out["a new job can start"] = await ns.batch(
        job_id="next",
        reason="r",
        visibility_query="WorkflowType='Nothing'",
        signal_operation=BatchOperationSignal(signal="s"),
    )
    out["new job"] = view(await ns.wait("next"))
    return out


async def s_tiny_rate(c):
    """A rate so low that the next operation is more than the 30 s task timeout away: those
    targets fail (after their retries) instead of waiting."""
    ns = await Ns(c, "rate").ready()
    for i in range(10):
        await ns.start(f"t{i}", "T")
    await ns.visible("WorkflowType='T'", 10)
    out = {}
    for name, rps in [("0.01", 0.01), ("1e-30", 1e-30)]:
        job = f"job-{name}"
        out[f"rps {name}: start"] = await ns.batch(
            job_id=job,
            reason="tiny",
            visibility_query="WorkflowType='T'",
            max_operations_per_second=rps,
            signal_operation=BatchOperationSignal(signal="s"),
        )
        out[f"rps {name}: describe"] = view(await ns.wait(job))
    return out


SCENARIOS = [
    s_validation,
    s_terminate_by_query,
    s_signal_executions,
    s_cancel_targets,
    s_delete_by_query,
    s_reset,
    s_update_options,
    s_activity_ops,
    s_bad_query_fails_job,
    s_limits_and_stop,
    s_deprecated_namespace,
    s_cancel_job,
    s_tiny_rate,
]


async def main(addr: str) -> None:
    c = await Client.connect(addr)
    out = {}
    results = await asyncio.gather(*[s(c) for s in SCENARIOS], return_exceptions=True)
    for s, res in zip(SCENARIOS, results):
        name = s.__name__[2:]
        if isinstance(res, BaseException):
            out[name] = {"error": f"{type(res).__name__}: {res}"}
        else:
            for k, v in res.items():
                out[f"{name} / {k}"] = v
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
