"""Visibility parity check: listing, counting and searching runs with the visibility query
language (custom search attributes, AND/OR/NOT, BETWEEN, IN, STARTS_WITH, GROUP BY, paging),
the older ListOpen/ListClosed/ListArchived/Scan APIs and GetSearchAttributes, driven with raw API
calls and printed as JSON so the Go Temporal server and rustify-temporal can be compared.

The Go server updates visibility asynchronously and rate-limits visibility calls per namespace,
so every step waits for its runs to be visible and retries rate-limited calls.

Usage: python e2e/visibility_parity.py HOST:PORT
"""

import asyncio
import json
import re
import sys
import time
import uuid
from datetime import timedelta
from pathlib import Path

from google.protobuf.timestamp_pb2 import Timestamp
from temporalio.api.command.v1 import (
    CancelWorkflowExecutionCommandAttributes,
    Command,
    CompleteWorkflowExecutionCommandAttributes,
    ContinueAsNewWorkflowExecutionCommandAttributes,
    FailWorkflowExecutionCommandAttributes,
    ModifyWorkflowPropertiesCommandAttributes,
    StartChildWorkflowExecutionCommandAttributes,
    UpsertWorkflowSearchAttributesCommandAttributes,
)
from temporalio.api.common.v1 import (
    Memo,
    Payload,
    RetryPolicy,
    SearchAttributes,
    WorkerVersionStamp,
    WorkflowExecution,
    WorkflowType,
)
from temporalio.api.enums.v1 import (
    CommandType,
    EventType,
    IndexedValueType,
    WorkflowExecutionStatus,
    WorkflowTaskFailedCause,
)
from temporalio.api.failure.v1 import Failure
from temporalio.api.filter.v1 import StartTimeFilter, StatusFilter, WorkflowExecutionFilter, WorkflowTypeFilter
from temporalio.api.namespace.v1 import NamespaceConfig
from temporalio.api.taskqueue.v1 import TaskQueue
from temporalio.api.workflowservice.v1 import (
    CountWorkflowExecutionsRequest,
    DescribeNamespaceRequest,
    GetSearchAttributesRequest,
    GetWorkflowExecutionHistoryRequest,
    ListArchivedWorkflowExecutionsRequest,
    ListClosedWorkflowExecutionsRequest,
    ListOpenWorkflowExecutionsRequest,
    ListWorkflowExecutionsRequest,
    PollWorkflowTaskQueueRequest,
    ResetWorkflowExecutionRequest,
    RespondWorkflowTaskCompletedRequest,
    ScanWorkflowExecutionsRequest,
    SignalWithStartWorkflowExecutionRequest,
    StartWorkflowExecutionRequest,
    TerminateWorkflowExecutionRequest,
    UpdateNamespaceRequest,
)
from temporalio.client import Client
from temporalio.service import RPCError

sys.path.insert(0, str(Path(__file__).parent))
import wft_parity as wp
from wft_parity import ready_namespace, secs

TAG = uuid.uuid4().hex[:8]
NS = "default"
ALIASES = {
    "Keyword01": "CustomKeywordField",
    "Int01": "CustomIntField",
    "Double01": "CustomDoubleField",
    "Bool01": "CustomBoolField",
    "Datetime01": "CustomDatetimeField",
    "Text01": "CustomTextField",
    "KeywordList01": "CustomKeywordListField",
}


def jp(v) -> Payload:
    return Payload(metadata={"encoding": b"json/plain"}, data=json.dumps(v).encode())


def sa(**kv) -> SearchAttributes:
    return SearchAttributes(indexed_fields={k: jp(v) for k, v in kv.items()})


def status_name(s: int) -> str:
    return WorkflowExecutionStatus.Name(s).replace("WORKFLOW_EXECUTION_STATUS_", "")


def tidy(message: str) -> str:
    """Go messages that print protos have random double spaces (on purpose, per build)."""
    return re.sub(r"\s+", " ", message.replace("\xa0", " "))


async def vis(fn, req, attempts: int = 200):
    """A visibility call, retried while the Go server rate-limits it. Errors become their code and message."""
    for _ in range(attempts):
        try:
            return await fn(req)
        except RPCError as e:
            if e.status.name == "RESOURCE_EXHAUSTED":
                await asyncio.sleep(0.25)
                continue
            return {"error": e.status.name, "message": tidy(e.message)}
    return {"error": "still rate limited"}


async def count(ws, q: str):
    r = await vis(ws.count_workflow_executions, CountWorkflowExecutionsRequest(namespace=NS, query=q))
    if isinstance(r, dict):
        return r
    if r.groups:
        return {
            "count": r.count,
            "groups": [
                (
                    [json.loads(v.data) for v in g.group_values],
                    g.count,
                    [v.metadata.get("type", b"").decode() for v in g.group_values],
                )
                for g in r.groups
            ],
        }
    return r.count


async def settle(ws, q: str, want: int, timeout: float = 45) -> int:
    """Wait until `q` counts `want` runs (the Go server indexes runs asynchronously)."""
    deadline = time.monotonic() + timeout
    while True:
        n = await count(ws, q)
        if n == want or time.monotonic() > deadline:
            return n
        await asyncio.sleep(0.3)


def ts(t) -> float:
    return t.seconds + t.nanos / 1e9


def info(e) -> dict:
    """What a listed run looks like, without values that differ between servers (ids, times, sizes)."""
    sas = {}
    for k, p in e.search_attributes.indexed_fields.items():
        sas[k] = [p.metadata.get("type", b"").decode(), p.metadata.get("encoding", b"").decode(), json.loads(p.data)]
    return {
        "wid": e.execution.workflow_id,
        "type": e.type.name,
        "status": status_name(e.status),
        "task_queue": e.task_queue,
        "history_length": e.history_length,
        "close_time": e.HasField("close_time"),
        "execution_duration": e.HasField("execution_duration"),
        "execution_time_not_before_start": ts(e.execution_time) >= ts(e.start_time),
        "history_size": e.history_size_bytes > 0,
        "transitions": e.state_transition_count > 0,
        "memo": {k: json.loads(v.data) for k, v in sorted(e.memo.fields.items())},
        "has_memo": e.HasField("memo"),
        "search_attributes": dict(sorted(sas.items())),
        "has_search_attributes": e.HasField("search_attributes"),
        "parent": e.parent_execution.workflow_id if e.HasField("parent_execution") else None,
        "root": e.root_execution.workflow_id if e.HasField("root_execution") else None,
        "root_is_self": e.root_execution.run_id == e.execution.run_id,
        "first_run_id": bool(e.first_run_id),
        "parent_namespace_id": bool(e.parent_namespace_id),
        "closed_after_start": (ts(e.close_time) >= ts(e.start_time)) if e.HasField("close_time") else None,
    }


async def list_ids(ws, q: str, size: int = 0, scan: bool = False, limit: int = 30):
    """Every page of a listing: the workflow ids on each page."""
    pages, token = [], b""
    for _ in range(limit):
        if scan:
            req = ScanWorkflowExecutionsRequest(namespace=NS, query=q, page_size=size, next_page_token=token)
            r = await vis(ws.scan_workflow_executions, req)
        else:
            req = ListWorkflowExecutionsRequest(namespace=NS, query=q, page_size=size, next_page_token=token)
            r = await vis(ws.list_workflow_executions, req)
        if isinstance(r, dict):
            pages.append(r)
            return pages
        pages.append([e.execution.workflow_id for e in r.executions])
        token = r.next_page_token
        if not token:
            return pages
    pages.append("…")
    return pages


async def list_infos(ws, q: str):
    r = await vis(ws.list_workflow_executions, ListWorkflowExecutionsRequest(namespace=NS, query=q))
    if isinstance(r, dict):
        return r
    return [info(e) for e in r.executions]


class Wf:
    """A run driven by hand: started with a request, its workflow tasks answered with commands."""

    def __init__(self, c: Client, name: str, wtype: str):
        self.ws = c.workflow_service
        self.wid = f"vis-{name}-{TAG}"
        self.tq = f"tq-{self.wid}"
        self.wtype = wtype
        self.run_id = ""

    async def start(self, **kw):
        tq = kw.pop("task_queue", self.tq)
        r = await self.ws.start_workflow_execution(
            StartWorkflowExecutionRequest(
                namespace=NS,
                workflow_id=self.wid,
                workflow_type=WorkflowType(name=self.wtype),
                task_queue=TaskQueue(name=tq),
                workflow_task_timeout=secs(10),
                request_id=str(uuid.uuid4()),
                **kw,
            )
        )
        self.run_id = r.run_id
        self.tq = tq
        return r

    async def task(self, commands, **kw):
        """Answer this run's next workflow task with `commands`."""
        for _ in range(10):
            t = await self.ws.poll_workflow_task_queue(
                PollWorkflowTaskQueueRequest(namespace=NS, task_queue=TaskQueue(name=self.tq), identity="vis"),
                timeout=timedelta(seconds=20),
            )
            if t.workflow_execution.workflow_id != self.wid:
                continue
            await self.ws.respond_workflow_task_completed(
                RespondWorkflowTaskCompletedRequest(
                    namespace=NS, task_token=t.task_token, commands=list(commands), identity="vis", **kw
                )
            )
            return
        raise RuntimeError(f"no workflow task for {self.wid}")

    async def try_task(self, commands) -> dict:
        """Answer the next workflow task; what the server said (refusals included)."""
        try:
            await self.task(commands)
            return {"code": "OK"}
        except RPCError as e:
            return {"code": e.status.name, "message": tidy(e.message)}

    async def history(self, run_id: str = "") -> list:
        h = await self.ws.get_workflow_execution_history(
            GetWorkflowExecutionHistoryRequest(
                namespace=NS, execution=WorkflowExecution(workflow_id=self.wid, run_id=run_id)
            )
        )
        return list(h.history.events)

    async def complete(self):
        await self.task(
            [
                Command(
                    command_type=CommandType.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
                    complete_workflow_execution_command_attributes=CompleteWorkflowExecutionCommandAttributes(),
                )
            ]
        )

    async def fail(self):
        await self.task(
            [
                Command(
                    command_type=CommandType.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION,
                    fail_workflow_execution_command_attributes=FailWorkflowExecutionCommandAttributes(
                        failure=Failure(message="boom")
                    ),
                )
            ]
        )

    async def cancel(self):
        await self.task(
            [
                Command(
                    command_type=CommandType.COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION,
                    cancel_workflow_execution_command_attributes=CancelWorkflowExecutionCommandAttributes(),
                )
            ]
        )

    async def terminate(self):
        await self.ws.terminate_workflow_execution(
            TerminateWorkflowExecutionRequest(
                namespace=NS, workflow_execution=WorkflowExecution(workflow_id=self.wid), reason="parity"
            )
        )


def upsert_cmd(attrs: SearchAttributes) -> Command:
    return Command(
        command_type=CommandType.COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES,
        upsert_workflow_search_attributes_command_attributes=UpsertWorkflowSearchAttributesCommandAttributes(
            search_attributes=attrs
        ),
    )


# ---------- scenarios ----------


async def s_search_attributes(c):
    r = await c.workflow_service.get_search_attributes(GetSearchAttributesRequest())
    keys = {k: IndexedValueType.Name(v) for k, v in sorted(r.keys.items())}
    return {"keys": keys, "count": len(keys)}


ERROR_QUERIES = [
    "WorkflowId = 'x' foo",
    "a == 1",
    "WorkflowId =",
    "WorkflowId = 'abc",
    "WorkflowId = 5b",
    "order = 1",
    "WorkflowId = 'a' and",
    "(WorkflowId = 'x'",
    "WorkflowId = 'x')",
    "where WorkflowId = 'x'",
    "Foo = 'x'",
    "ORDER BY Foo",
    "`Workflow Id` = 'x'",
    "Status = 'x'",
    "x.y = 1",
    "WorkflowId = 'x' ORDER BY StartTime",
    "ORDER BY StartTime DESC",
    "ORDER BY CustomTextField",
    "WorkflowId = 'x' LIMIT 5",
    "GROUP BY WorkflowType",
    "GROUP BY ExecutionStatus, WorkflowType",
    "GROUP BY ExecutionStatus ORDER BY StartTime",
    "WorkflowId LIKE 'x'",
    "WorkflowId REGEXP 'x'",
    "WorkflowId <=> 'x'",
    "HistoryLength = 'x'",
    "HistoryLength STARTS_WITH 'x'",
    "ExecutionStatus = 'Bogus'",
    "ExecutionStatus = 99",
    "ExecutionStatus = 1.5",
    "ExecutionStatus = true",
    "ExecutionStatus STARTS_WITH 'Running'",
    "WorkflowId = Running",
    "WorkflowId",
    "1",
    "WorkflowId = NULL",
    "WorkflowId = (1)",
    "WorkflowId = :foo",
    "WorkflowId IS TRUE",
    "StartTime > NOW() - 'abc'",
    "StartTime > NOW() * 2",
    "StartTime > foo()",
    "StartTime > NOW(1)",
    "StartTime > '2020-01-01'",
    "WorkflowId > NOW()",
    "WorkflowId = 'a' + 'b'",
    "CustomTextField BETWEEN 'a' AND 'b'",
    "CustomBoolField BETWEEN true AND false",
    "CustomTextField = ''",
    "CustomTextField = '   '",
    "CustomTextField > 'a'",
    "CustomTextField STARTS_WITH 'a'",
    "CustomKeywordListField < 'x'",
    "CustomKeywordListField STARTS_WITH 'x'",
    "CustomKeywordListField = ('a', 'b')",
    "CustomBoolField = 'true'",
    "CustomBoolField = 1",
    "CustomIntField = ~5",
    "CustomIntField = -'5'",
    "CustomIntField = 'five'",
    "CustomDoubleField = 0x1F",
    "CustomDatetimeField = 'nope'",
    "CustomKeywordField = 5",
    "CustomKeywordField = true",
    "ExecutionDuration > 'abc'",
    "ExecutionDuration > 1.5",
    "ExecutionDuration > '1:75:00'",
    "Keyword02 = 'x' AND CustomKeywordField = 5",
    "StartTime = CloseTime",
    # The Go parser's limits: 200 nested parentheses, NOTs or unary operators, a tree 1000 deep.
    "(" * 200 + "WorkflowId = 'x'" + ")" * 200,
    "NOT " * 200 + "WorkflowId = 'x'",
    "HistoryLength = " + "- " * 200 + "5",
    "WorkflowId IN " + "(" * 200 + "'x'" + ")" * 200,
    " AND ".join(["WorkflowId = 'x'"] * 996),
    " OR ".join(["WorkflowId = 'x'"] * 5000),
    "HistoryLength = " + "+".join(["1"] * 2000),
]

OK_QUERIES = [
    "",
    "WorkflowId = 'x';",
    "WorkflowId = 'a' -- comment",
    "WorkflowId = 'a' HAVING 1",
    "ExecutionStatus = 'WORKFLOW_EXECUTION_STATUS_RUNNING' AND WorkflowId = 'none'",
    "ScheduleId = 'x'",
    "TemporalWorkflowId = 'x'",
    "ChangeVersion = 'x'",
    "TemporalScheduledById = 'x'",
    "Keyword05 = 'unmapped field'",
    "ExecutionDuration > '1:30:00'",
    "ExecutionDuration < '2d'",
    "StartTime > NOW() + 300000000000",
    "CustomDatetimeField < 1700000000000000000",
    "HistoryLength = 99999999999999999999",
    "(" * 199 + "WorkflowId = 'x'" + ")" * 199,
    "NOT " * 199 + "WorkflowId = 'x'",
    "HistoryLength = " + "- " * 199 + "5",
    " AND ".join(["WorkflowId = 'x'"] * 995),
    "WorkflowId IN (" + ", ".join(["'a'"] * 20000) + ")",
]


async def s_query_errors(c):
    ws = c.workflow_service
    out = {}
    for q in ERROR_QUERIES + OK_QUERIES:
        name = q if len(q) < 80 else f"{q[:40]}…{q[-20:]} ({len(q)} chars)"
        out[f"count {name!r}"] = await count(ws, q)
    for q in ["Foo = 'x'", "WorkflowId = 'x' foo", "ORDER BY StartTime", "GROUP BY ExecutionStatus"]:
        r = await vis(ws.list_workflow_executions, ListWorkflowExecutionsRequest(namespace=NS, query=q))
        out[f"list {q!r}"] = r if isinstance(r, dict) else [e.execution.workflow_id for e in r.executions]
        r = await vis(ws.scan_workflow_executions, ScanWorkflowExecutionsRequest(namespace=NS, query=q))
        out[f"scan {q!r}"] = r if isinstance(r, dict) else [e.execution.workflow_id for e in r.executions]
    r = await vis(ws.list_workflow_executions, ListWorkflowExecutionsRequest(namespace=NS, next_page_token=b"garbage"))
    out["bad page token"] = r["error"] if isinstance(r, dict) else "OK"
    for name, fn, req in [
        ("list", ws.list_workflow_executions, ListWorkflowExecutionsRequest(namespace="no-such-ns")),
        ("scan", ws.scan_workflow_executions, ScanWorkflowExecutionsRequest(namespace="no-such-ns")),
        ("count", ws.count_workflow_executions, CountWorkflowExecutionsRequest(namespace="no-such-ns")),
        ("open", ws.list_open_workflow_executions, ListOpenWorkflowExecutionsRequest(namespace="no-such-ns")),
        ("closed", ws.list_closed_workflow_executions, ListClosedWorkflowExecutionsRequest(namespace="no-such-ns")),
    ]:
        r = await vis(fn, req)
        out[f"unknown namespace: {name}"] = r if isinstance(r, dict) else "OK"
    return out


async def s_dataset(c):
    """Seven runs with every kind of custom search attribute, closed in a known order."""
    ws = c.workflow_service
    wtype = f"VisData-{TAG}"
    runs = {n: Wf(c, f"data-{n}", wtype) for n in ["r1", "r2", "r3", "r4", "r5", "r6", "r7"]}
    await runs["r1"].start(
        memo=Memo(fields={"m": jp("one")}),
        search_attributes=sa(
            CustomKeywordField="alpha",
            CustomIntField=1,
            CustomDoubleField=1.5,
            CustomBoolField=True,
            CustomDatetimeField="2024-01-01T00:00:00Z",
            CustomTextField="hello world",
            CustomKeywordListField=["a", "b"],
        ),
    )
    await asyncio.sleep(0.05)
    await runs["r2"].start(
        search_attributes=sa(
            CustomKeywordField="beta",
            CustomIntField=2,
            CustomDoubleField=2.5,
            CustomBoolField=False,
            CustomDatetimeField="2024-06-01T12:30:00.5Z",
            CustomTextField="quick brown fox",
            CustomKeywordListField=["b", "c"],
        )
    )
    await asyncio.sleep(0.05)
    await runs["r3"].start(
        search_attributes=sa(CustomKeywordField="alpha_x", CustomIntField=3, CustomKeywordListField=["A"])
    )
    await asyncio.sleep(0.05)
    await runs["r4"].start(task_queue=f"tq-vis-other-{TAG}")
    await asyncio.sleep(0.05)
    await runs["r5"].start(
        search_attributes=sa(CustomKeywordField="gamma", CustomIntField=10, CustomTextField="Hello-World"),
        memo=Memo(fields={"m": jp({"nested": [1, 2]})}),
    )
    await asyncio.sleep(0.05)
    await runs["r6"].start(search_attributes=sa(CustomDatetimeField="2024-03-01T08:00:00+08:00"))
    await asyncio.sleep(0.05)
    await runs["r7"].start(workflow_run_timeout=secs(2))
    # Close them one after another so close times are ordered: r7 (timeout) last.
    await runs["r1"].complete()
    await asyncio.sleep(0.1)
    await runs["r2"].fail()
    await asyncio.sleep(0.1)
    await runs["r3"].terminate()
    await asyncio.sleep(0.1)
    await runs["r6"].cancel()
    base = f"WorkflowType = '{wtype}'"
    out = {"all visible": await settle(ws, base, 7)}
    out["closed visible"] = await settle(ws, f"{base} AND CloseTime IS NOT NULL", 5, timeout=60)
    queries = [
        "",
        "ExecutionStatus = 'Running'",
        "ExecutionStatus = 'Completed'",
        "ExecutionStatus = 'Failed'",
        "ExecutionStatus = 'Terminated'",
        "ExecutionStatus = 'Canceled'",
        "ExecutionStatus = 'TimedOut'",
        "ExecutionStatus = 2",
        "ExecutionStatus != 'Running'",
        "ExecutionStatus IN ('Failed', 'Canceled')",
        "ExecutionStatus NOT IN ('Running', 'Completed')",
        "ExecutionStatus > 'Completed'",
        "ExecutionStatus BETWEEN 2 AND 4",
        "CustomKeywordField = 'alpha'",
        "CustomKeywordField != 'alpha'",
        "CustomKeywordField < 'beta'",
        "CustomKeywordField >= 'beta'",
        "CustomKeywordField IN ('alpha', 'gamma', 'none')",
        "CustomKeywordField NOT IN ('alpha')",
        "CustomKeywordField STARTS_WITH 'alpha'",
        "CustomKeywordField STARTS_WITH 'ALPHA'",
        "CustomKeywordField STARTS_WITH 'alpha_'",
        "CustomKeywordField STARTS_WITH 'alpha%'",
        "CustomKeywordField NOT STARTS_WITH 'alpha'",
        "CustomKeywordField BETWEEN 'a' AND 'b'",
        "CustomKeywordField NOT BETWEEN 'a' AND 'b'",
        "CustomKeywordField IS NULL",
        "CustomKeywordField IS NOT NULL",
        "Keyword01 = 'alpha'",
        "CustomIntField > 1",
        "CustomIntField BETWEEN 1 AND 3",
        "CustomIntField NOT BETWEEN 2 AND 3",
        "CustomIntField = 1.0",
        "CustomIntField IN (1, 10)",
        "CustomIntField < 2.5",
        "CustomIntField = -1",
        "CustomDoubleField >= 2",
        "CustomDoubleField = 1.5",
        "CustomBoolField = true",
        "CustomBoolField = false",
        "CustomBoolField != true",
        "CustomDatetimeField > '2024-03-01T00:00:00Z'",
        "CustomDatetimeField = '2024-01-01T00:00:00Z'",
        "CustomDatetimeField >= '2024-01-01T00:00:00Z'",
        "CustomDatetimeField = '2024-06-01T12:30:00.5Z'",
        "CustomDatetimeField BETWEEN '2024-02-01T00:00:00Z' AND '2024-12-31T00:00:00Z'",
        "CustomDatetimeField < '2024-03-01T00:00:00.001Z'",
        "CustomTextField = 'hello'",
        "CustomTextField = 'world fox'",
        "CustomTextField = 'HELLO'",
        "CustomTextField != 'hello'",
        "CustomTextField = 'hello-world'",
        "CustomTextField = 'brown quick'",
        "CustomTextField = 'hell'",
        "CustomKeywordListField = 'a'",
        "CustomKeywordListField = 'B'",
        "CustomKeywordListField IN ('c', 'z')",
        "CustomKeywordListField != 'a'",
        "CustomKeywordListField NOT IN ('a', 'b')",
        "CustomKeywordListField = 'a b'",
        "HistoryLength = 5",
        "HistoryLength > 0",
        "HistoryLength IS NULL",
        "ExecutionDuration > 0",
        "ExecutionDuration < '1h'",
        "StateTransitionCount > 0",
        "HistorySizeBytes > 0",
        "CloseTime IS NULL",
        "CloseTime IS NOT NULL",
        "StartTime > NOW() - '1h'",
        "StartTime < NOW() - '1h'",
        "CloseTime > '2020-01-01T00:00:00Z'",
        "ExecutionTime > '2020-01-01T00:00:00Z' AND ExecutionTime < NOW() + '1m'",
        f"TaskQueue = 'tq-vis-other-{TAG}'",
        f"TaskQueue != 'tq-vis-other-{TAG}'",
        f"WorkflowId = 'vis-data-r1-{TAG}'",
        "WorkflowId STARTS_WITH 'vis-data-r'",
        f"WorkflowId IN ('vis-data-r1-{TAG}', 'vis-data-r5-{TAG}')",
        "ParentWorkflowId IS NULL",
        "RootWorkflowId IS NOT NULL",
        "TemporalNamespaceDivision IS NULL",
        "TemporalNamespaceDivision = 'x'",
        "CustomKeywordField = 'alpha' OR CustomIntField = 2",
        "NOT CustomKeywordField = 'alpha'",
        "NOT (CustomIntField > 1 AND CustomIntField < 10)",
        "(CustomKeywordField = 'alpha' OR CustomKeywordField = 'beta') AND ExecutionStatus = 'Failed'",
        "CustomKeywordField = 'alpha' OR CustomKeywordField = 'beta' AND ExecutionStatus = 'Failed'",
        "`CustomKeywordField` = 'beta'",
        'CustomKeywordField = "gamma"',
        "CustomKeywordField = 'it''s'",
    ]
    for q in queries:
        full = f"{base} AND ({q})" if q else base
        out[f"count {q!r}"] = await count(ws, full)
        out[f"list {q!r}"] = (await list_ids(ws, full))[0]
    out["count GROUP BY ExecutionStatus"] = await count(ws, f"{base} GROUP BY ExecutionStatus")
    out["count GROUP BY TemporalNamespaceDivision"] = await count(ws, f"{base} GROUP BY TemporalNamespaceDivision")
    out["count empty GROUP BY"] = await count(ws, f"{base} AND CustomIntField = 99 GROUP BY ExecutionStatus")
    out["list ignores GROUP BY"] = (await list_ids(ws, f"{base} GROUP BY ExecutionStatus"))[0]
    for size in (1, 2, 3, 7, 1000, 1001, -1):
        out[f"pages of {size}"] = await list_ids(ws, base, size)
    out["scan pages of 3"] = await list_ids(ws, base, 3, scan=True)
    out["infos"] = await list_infos(ws, base)
    # ListOpen / ListClosed with filters.
    out.update(await open_closed(ws, wtype, runs))
    for r in runs.values():
        out[f"{r.wid} run id listed"] = await count(ws, f"RunId = '{r.run_id}'")
    return out


async def open_closed(ws, wtype: str, runs: dict) -> dict:
    out = {}

    def ids(r):
        return r if isinstance(r, dict) else [e.execution.workflow_id for e in r.executions]

    async def open_(size=0, token=b"", **kw):
        return await vis(
            ws.list_open_workflow_executions,
            ListOpenWorkflowExecutionsRequest(namespace=NS, maximum_page_size=size, next_page_token=token, **kw),
        )

    async def closed(size=0, token=b"", **kw):
        return await vis(
            ws.list_closed_workflow_executions,
            ListClosedWorkflowExecutionsRequest(namespace=NS, maximum_page_size=size, next_page_token=token, **kw),
        )

    tf = WorkflowTypeFilter(name=wtype)
    out["open by type"] = ids(await open_(type_filter=tf))
    out["open by id"] = ids(await open_(execution_filter=WorkflowExecutionFilter(workflow_id=runs["r5"].wid)))
    out["open by id of closed run"] = ids(
        await open_(execution_filter=WorkflowExecutionFilter(workflow_id=runs["r1"].wid))
    )
    first = await open_(size=1, type_filter=tf)
    out["open page 1"] = ids(first)
    if not isinstance(first, dict):
        out["open page 2"] = ids(await open_(size=1, token=first.next_page_token, type_filter=tf))
    now = Timestamp()
    now.GetCurrentTime()
    hour_ago = Timestamp(seconds=now.seconds - 3600)
    later = Timestamp(seconds=now.seconds + 3600)
    out["open started in last hour"] = ids(
        await open_(type_filter=tf, start_time_filter=StartTimeFilter(earliest_time=hour_ago, latest_time=later))
    )
    out["open started before an hour ago"] = ids(
        await open_(type_filter=tf, start_time_filter=StartTimeFilter(latest_time=hour_ago))
    )
    out["open started since epoch"] = ids(
        await open_(type_filter=tf, start_time_filter=StartTimeFilter(earliest_time=Timestamp()))
    )
    out["open earliest after latest"] = ids(
        await open_(type_filter=tf, start_time_filter=StartTimeFilter(earliest_time=later, latest_time=hour_ago))
    )
    out["closed by type"] = ids(await closed(type_filter=tf))
    out["closed by id"] = ids(await closed(execution_filter=WorkflowExecutionFilter(workflow_id=runs["r2"].wid)))
    for st in [
        "COMPLETED",
        "FAILED",
        "TERMINATED",
        "CANCELED",
        "TIMED_OUT",
        "CONTINUED_AS_NEW",
        "RUNNING",
        "UNSPECIFIED",
    ]:
        v = WorkflowExecutionStatus.Value(f"WORKFLOW_EXECUTION_STATUS_{st}")
        r = ids(await closed(status_filter=StatusFilter(status=v)))
        out[f"closed status {st}"] = r if isinstance(r, dict) else [w for w in r if TAG in w and "data" in w]
    out["closed status 99"] = ids(await closed(status_filter=StatusFilter(status=99)))
    out["closed in last hour"] = ids(
        await closed(type_filter=tf, start_time_filter=StartTimeFilter(earliest_time=hour_ago))
    )
    out["closed before an hour ago"] = ids(
        await closed(type_filter=tf, start_time_filter=StartTimeFilter(latest_time=hour_ago))
    )
    out["closed earliest after latest"] = ids(
        await closed(type_filter=tf, start_time_filter=StartTimeFilter(earliest_time=later, latest_time=hour_ago))
    )
    page = await closed(size=2, type_filter=tf)
    out["closed page 1"] = ids(page)
    if not isinstance(page, dict):
        out["closed page 2"] = ids(await closed(size=2, token=page.next_page_token, type_filter=tf))
    out["closed quote in id"] = ids(await closed(execution_filter=WorkflowExecutionFilter(workflow_id="it's")))
    return out


async def s_upsert(c):
    """Search attributes and memo changed by the workflow are searchable."""
    ws = c.workflow_service
    wtype = f"VisUpsert-{TAG}"
    r = Wf(c, "upsert", wtype)
    await r.start(search_attributes=sa(CustomKeywordField="before", CustomIntField=1))
    base = f"WorkflowType = '{wtype}'"
    out = {"visible": await settle(ws, base, 1)}
    out["before"] = await settle(ws, f"{base} AND CustomKeywordField = 'before'", 1)
    await r.task([upsert_cmd(sa(CustomKeywordField="after", CustomBoolField=True, CustomKeywordListField=["x"]))])
    out["after"] = await settle(ws, f"{base} AND CustomKeywordField = 'after'", 1)
    out["before gone"] = await count(ws, f"{base} AND CustomKeywordField = 'before'")
    out["int kept"] = await count(ws, f"{base} AND CustomIntField = 1")
    out["bool added"] = await count(ws, f"{base} AND CustomBoolField = true")
    out["info after upsert"] = await list_infos(ws, base)
    # A null value removes the attribute; memo changes too.
    await ws.signal_workflow_execution(
        wp.SignalWorkflowExecutionRequest(
            namespace=NS, workflow_execution=WorkflowExecution(workflow_id=r.wid), signal_name="s", request_id="x"
        )
    )
    await r.task(
        [
            upsert_cmd(
                SearchAttributes(indexed_fields={"CustomIntField": Payload(metadata={"encoding": b"binary/null"})})
            ),
            Command(
                command_type=CommandType.COMMAND_TYPE_MODIFY_WORKFLOW_PROPERTIES,
                modify_workflow_properties_command_attributes=ModifyWorkflowPropertiesCommandAttributes(
                    upserted_memo=Memo(fields={"note": jp("changed")})
                ),
            ),
        ]
    )
    out["int removed"] = await settle(ws, f"{base} AND CustomIntField IS NULL", 1)
    out["info after removal"] = await list_infos(ws, base)
    await r.terminate()
    out["closed"] = await settle(ws, f"{base} AND ExecutionStatus = 'Terminated'", 1)
    out["info closed"] = await list_infos(ws, base)
    return out


async def s_children(c):
    """Parent, child and continue-as-new runs: parent and root executions."""
    ws = c.workflow_service
    wtype = f"VisFamily-{TAG}"
    parent = Wf(c, "parent", wtype)
    await parent.start()
    child_id = f"vis-child-{TAG}"
    await parent.task(
        [
            Command(
                command_type=CommandType.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
                start_child_workflow_execution_command_attributes=StartChildWorkflowExecutionCommandAttributes(
                    namespace=NS,
                    workflow_id=child_id,
                    workflow_type=WorkflowType(name=wtype),
                    task_queue=TaskQueue(name=f"tq-vis-child-{TAG}"),
                    workflow_task_timeout=secs(10),
                ),
            )
        ]
    )
    base = f"WorkflowType = '{wtype}'"
    out = {"visible": await settle(ws, base, 2)}
    child = Wf(c, "child", wtype)
    child.wid, child.tq = child_id, f"tq-vis-child-{TAG}"
    await child.task(
        [
            Command(
                command_type=CommandType.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION,
                continue_as_new_workflow_execution_command_attributes=ContinueAsNewWorkflowExecutionCommandAttributes(
                    workflow_type=WorkflowType(name=wtype),
                    task_queue=TaskQueue(name=child.tq),
                    workflow_task_timeout=secs(10),
                ),
            )
        ]
    )
    out["continued"] = await settle(ws, f"{base} AND ExecutionStatus = 'ContinuedAsNew'", 1)
    out["all runs"] = await settle(ws, base, 3)
    out["children"] = await count(ws, f"{base} AND ParentWorkflowId = '{parent.wid}'")
    out["by root"] = await count(ws, f"{base} AND RootWorkflowId = '{parent.wid}'")
    out["by root run"] = await count(ws, f"{base} AND RootRunId = '{parent.run_id}'")
    out["top level"] = await count(ws, f"{base} AND ParentWorkflowId IS NULL")
    out["groups"] = await count(ws, f"{base} GROUP BY ExecutionStatus")
    out["infos"] = await list_infos(ws, base)
    await parent.terminate()
    return out


async def s_archived(c):
    ws = c.workflow_service
    out = {}
    for name, req in [
        ("default", ListArchivedWorkflowExecutionsRequest(namespace=NS)),
        ("page size too big", ListArchivedWorkflowExecutionsRequest(namespace=NS, page_size=20000)),
        ("page size at limit", ListArchivedWorkflowExecutionsRequest(namespace=NS, page_size=10000)),
        ("unknown namespace", ListArchivedWorkflowExecutionsRequest(namespace="no-such-ns")),
        ("with query", ListArchivedWorkflowExecutionsRequest(namespace=NS, query="WorkflowId = 'x'")),
    ]:
        r = await vis(ws.list_archived_workflow_executions, req)
        out[name] = r if isinstance(r, dict) else [e.execution.workflow_id for e in r.executions]
    return out


async def s_start_validation(c):
    """Search attributes of a new run are checked against the namespace's aliases and types."""
    out = {}
    cases = {
        "unmapped alias": sa(NotRegistered="x"),
        "system attribute": sa(WorkflowId="x"),
        "internal predefined": sa(TemporalWorkerDeployment="x"),
        "whitelisted predefined": sa(BinaryChecksums=["x"]),
        "wrong type": sa(CustomIntField="five"),
        "float for int": sa(CustomIntField=1.5),
        "bad datetime": sa(CustomDatetimeField="yesterday"),
        "list for keyword": sa(CustomKeywordField=["a", "b"]),
        "one-item list for keyword": sa(CustomKeywordField=["a"]),
        "string for keyword list": sa(CustomKeywordListField="a"),
        "null value": SearchAttributes(
            indexed_fields={"CustomKeywordField": Payload(metadata={"encoding": b"binary/null"})}
        ),
        "too long value": sa(CustomKeywordField="x" * 3000),
        "unmapped field name": sa(Keyword03="x"),
    }
    for i, (name, attrs) in enumerate(cases.items()):
        r = Wf(c, f"validate-{i}", f"VisValidate-{TAG}")
        try:
            await r.start(search_attributes=attrs)
            out[name] = "OK"
        except RPCError as e:
            out[name] = {"error": e.status.name, "message": tidy(e.message)}
    return out


async def s_namespace_aliases(c):
    """Registering custom search attribute aliases through UpdateNamespace."""
    ws = c.workflow_service

    async def update(aliases):
        try:
            await ws.update_namespace(
                UpdateNamespaceRequest(namespace=NS, config=NamespaceConfig(custom_search_attribute_aliases=aliases))
            )
            return "OK"
        except RPCError as e:
            return {"error": e.status.name, "message": tidy(e.message)}

    out = {
        "field taken": await update({"Keyword01": "Other"}),
        "alias taken": await update({"Keyword02": "CustomKeywordField"}),
        "new alias": await update({"Keyword03": "ThirdKeyword"}),
        "free a field": await update({"Keyword03": ""}),
    }
    d = await ws.describe_namespace(DescribeNamespaceRequest(namespace=NS))
    out["aliases"] = dict(sorted(d.config.custom_search_attribute_aliases.items()))
    return out


async def register_aliases(c) -> None:
    ws = c.workflow_service
    await ws.update_namespace(
        UpdateNamespaceRequest(namespace=NS, config=NamespaceConfig(custom_search_attribute_aliases=ALIASES))
    )
    # The Go server's namespace cache picks the aliases up after a while.
    probe = " AND ".join(f"{a} IS NULL" for a in ALIASES.values())
    for _ in range(200):
        if not isinstance(await count(ws, probe), dict):
            return
        await asyncio.sleep(0.5)
    raise RuntimeError("aliases never became usable")


def failed_tasks(events) -> list:
    """The workflow task failures in a history: cause and message."""
    return [
        [
            WorkflowTaskFailedCause.Name(e.workflow_task_failed_event_attributes.cause),
            tidy(e.workflow_task_failed_event_attributes.failure.message),
        ]
        for e in events
        if e.event_type == EventType.EVENT_TYPE_WORKFLOW_TASK_FAILED
    ]


def started_search_attributes(events) -> dict:
    a = events[0].workflow_execution_started_event_attributes
    return {
        "search_attributes": {k: json.loads(v.data) for k, v in sorted(a.search_attributes.indexed_fields.items())},
        "memo": {k: json.loads(v.data) for k, v in sorted(a.memo.fields.items())},
    }


async def s_command_validation(c):
    """Bad search attributes in commands fail the workflow task, as on the Go server."""
    ws = c.workflow_service
    r = Wf(c, "cmdsa", f"VisCommands-{TAG}")
    await r.start()
    child = StartChildWorkflowExecutionCommandAttributes(
        namespace=NS,
        workflow_id=f"vis-cmdsa-child-{TAG}",
        workflow_type=WorkflowType(name="Child"),
        task_queue=TaskQueue(name=f"tq-vis-cmdsa-child-{TAG}"),
    )
    can = ContinueAsNewWorkflowExecutionCommandAttributes(workflow_type=WorkflowType(name=f"VisCommands-{TAG}"))
    out = {}
    cases = [
        ("upsert unmapped alias", [upsert_cmd(sa(NotRegistered="x"))]),
        ("upsert wrong type", [upsert_cmd(sa(CustomIntField="abc"))]),
        ("upsert system attribute", [upsert_cmd(sa(ExecutionStatus="x"))]),
        ("upsert nothing", [upsert_cmd(SearchAttributes())]),
        ("upsert unset", [Command(command_type=CommandType.COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES)]),
    ]
    for name, attrs in [("unmapped", sa(NotRegistered="x")), ("wrong type", sa(CustomBoolField="yes"))]:
        bad_child = StartChildWorkflowExecutionCommandAttributes()
        bad_child.CopyFrom(child)
        bad_child.search_attributes.CopyFrom(attrs)
        cases.append(
            (
                f"child {name}",
                [
                    Command(
                        command_type=CommandType.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
                        start_child_workflow_execution_command_attributes=bad_child,
                    )
                ],
            )
        )
        bad_can = ContinueAsNewWorkflowExecutionCommandAttributes()
        bad_can.CopyFrom(can)
        bad_can.search_attributes.CopyFrom(attrs)
        cases.append(
            (
                f"continue-as-new {name}",
                [
                    Command(
                        command_type=CommandType.COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION,
                        continue_as_new_workflow_execution_command_attributes=bad_can,
                    )
                ],
            )
        )
    for name, cmds in cases:
        out[name] = await r.try_task(cmds)
    out["good upsert after refusals"] = await r.try_task([upsert_cmd(sa(CustomKeywordField="fine"))])
    events = await r.history()
    out["failed tasks in history"] = failed_tasks(events)
    out["searchable"] = await settle(ws, f"WorkflowId = '{r.wid}' AND CustomKeywordField = 'fine'", 1)
    # Signal-with-start checks search attributes even when the workflow is running.
    for name, attrs in [("unmapped", sa(NotRegistered="x")), ("wrong type", sa(CustomIntField="abc"))]:
        try:
            await ws.signal_with_start_workflow_execution(
                SignalWithStartWorkflowExecutionRequest(
                    namespace=NS,
                    workflow_id=r.wid,
                    workflow_type=WorkflowType(name=r.wtype),
                    task_queue=TaskQueue(name=r.tq),
                    signal_name="s",
                    search_attributes=attrs,
                    request_id=str(uuid.uuid4()),
                )
            )
            out[f"signal-with-start running, {name}"] = "OK"
        except RPCError as e:
            out[f"signal-with-start running, {name}"] = {"code": e.status.name, "message": tidy(e.message)}
    out["signals received"] = sum(
        1 for e in await r.history() if e.event_type == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED
    )
    await r.terminate()
    return out


async def s_retry(c):
    """A retried run starts with the first run's memo and search attributes (not upserted ones
    nor BuildIds), as the Go server's retries do."""
    ws = c.workflow_service
    wtype = f"VisRetry-{TAG}"
    r = Wf(c, "retry", wtype)
    await r.start(
        search_attributes=sa(CustomKeywordField="at start"),
        memo=Memo(fields={"m": jp("start")}),
        retry_policy=RetryPolicy(initial_interval=secs(1), maximum_attempts=2),
    )
    await r.task(
        [
            upsert_cmd(sa(CustomKeywordField="upserted", CustomIntField=7)),
            Command(
                command_type=CommandType.COMMAND_TYPE_MODIFY_WORKFLOW_PROPERTIES,
                modify_workflow_properties_command_attributes=ModifyWorkflowPropertiesCommandAttributes(
                    upserted_memo=Memo(fields={"m": jp("changed")})
                ),
            ),
            Command(
                command_type=CommandType.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION,
                fail_workflow_execution_command_attributes=FailWorkflowExecutionCommandAttributes(
                    failure=Failure(message="try again")
                ),
            ),
        ],
        worker_version_stamp=WorkerVersionStamp(build_id="b1"),
    )
    base = f"WorkflowType = '{wtype}'"
    out = {"runs": await settle(ws, base, 2)}
    out["infos"] = await list_infos(ws, base)
    out["retry start event"] = started_search_attributes(await r.history())
    out["retry run by start value"] = await count(ws, f"{base} AND CustomKeywordField = 'at start'")
    out["build ids"] = await count(ws, f"{base} AND BuildIds = 'unversioned:b1'")
    await r.terminate()
    return out


async def s_reset_build_ids(c):
    """A reset run keeps the BuildIds of the workflow tasks before the reset point."""
    ws = c.workflow_service
    wtype = f"VisReset-{TAG}"
    r = Wf(c, "reset", wtype)
    await r.start()
    await r.task([], worker_version_stamp=WorkerVersionStamp(build_id="b1"))
    await ws.signal_workflow_execution(
        wp.SignalWorkflowExecutionRequest(
            namespace=NS, workflow_execution=WorkflowExecution(workflow_id=r.wid), signal_name="s", request_id="y"
        )
    )
    await r.task([], worker_version_stamp=WorkerVersionStamp(build_id="b2"))
    base = f"WorkflowType = '{wtype}'"
    out = {"before reset": await settle(ws, f"{base} AND BuildIds = 'unversioned:b2'", 1)}
    reset = await ws.reset_workflow_execution(
        ResetWorkflowExecutionRequest(
            namespace=NS,
            workflow_execution=WorkflowExecution(workflow_id=r.wid),
            reason="parity",
            workflow_task_finish_event_id=8,
            request_id=str(uuid.uuid4()),
        )
    )
    out["runs"] = await settle(ws, f"{base} AND ExecutionStatus = 'Terminated'", 1)
    out["reset run keeps b1"] = await settle(ws, f"RunId = '{reset.run_id}' AND BuildIds = 'unversioned:b1'", 1)
    out["reset run without b2"] = await count(ws, f"RunId = '{reset.run_id}' AND BuildIds = 'unversioned:b2'")
    out["infos"] = await list_infos(ws, base)
    await r.terminate()
    return out


SCENARIOS = [
    s_search_attributes,
    s_query_errors,
    s_dataset,
    s_upsert,
    s_children,
    s_archived,
    s_start_validation,
    s_command_validation,
    s_retry,
    s_reset_build_ids,
]


async def main(addr: str) -> None:
    global NS
    c = await Client.connect(addr)
    NS = wp.NS = await ready_namespace(c)
    await register_aliases(c)
    out = {}
    # One at a time: queries see every run of the namespace, and calls are rate-limited.
    for s in SCENARIOS + [s_namespace_aliases]:
        name = s.__name__[2:]
        try:
            res = await s(c)
        except Exception as e:  # noqa: BLE001
            out[name] = {"error": f"{type(e).__name__}: {e}"}
            continue
        for k, v in res.items():
            out[f"{name} / {k}"] = v
    text = json.dumps(out, indent=1).replace(TAG, "<tag>").replace(NS, "<ns>")
    print(re.sub(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", "<uuid>", text))


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
