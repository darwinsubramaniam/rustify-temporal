"""Workers and task queues parity check: DescribeTaskQueue (legacy and enhanced modes), poller
tracking, backlog stats, ListTaskQueuePartitions, UpdateTaskQueueConfig, the worker registry
(RecordWorkerHeartbeat, ListWorkers, CountWorkers, DescribeWorker, ShutdownWorker) and the
operations that are off by default, driven with raw API calls and printed as JSON so the Go
Temporal server and rustify-temporal can be compared.

Usage: python e2e/task_queue_parity.py HOST:PORT
"""

import asyncio
import json
import re
import sys
import time
import uuid
from datetime import timedelta
from pathlib import Path

from google.protobuf.json_format import MessageToDict
from temporalio.api.common.v1 import Priority, WorkflowExecution, WorkflowType
from temporalio.api.deployment.v1 import WorkerDeploymentVersion
from temporalio.api.enums.v1 import TaskQueueKind
from temporalio.api.namespace.v1 import UpdateNamespaceInfo
from temporalio.api.taskqueue.v1 import RateLimit, TaskQueue, TaskQueueMetadata, TaskQueueVersionSelection
from temporalio.api.worker.v1 import WorkerHeartbeat, WorkerHostInfo
from temporalio.api.workflowservice.v1 import (
    CountWorkersRequest,
    DescribeNamespaceRequest,
    DescribeTaskQueueRequest,
    DescribeWorkerRequest,
    FetchWorkerConfigRequest,
    ListTaskQueuePartitionsRequest,
    ListWorkersRequest,
    PollActivityTaskQueueRequest,
    PollWorkflowExecutionTimeSkippingRequest,
    PollWorkflowTaskQueueRequest,
    RecordWorkerHeartbeatRequest,
    ShutdownWorkerRequest,
    StartWorkflowExecutionRequest,
    UpdateNamespaceRequest,
    UpdateTaskQueueConfigRequest,
    UpdateWorkerConfigRequest,
)
from temporalio.client import Client
from temporalio.service import RPCError

sys.path.insert(0, str(Path(__file__).parent))
import wft_parity as wp
from wft_parity import Run, ready_namespace

RL = UpdateTaskQueueConfigRequest.RateLimitUpdate
STICKY = TaskQueueKind.TASK_QUEUE_KIND_STICKY
WF, ACT, NEXUS = 1, 2, 3


def ns() -> str:
    return wp.NS


def uniq(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


def canon(v, key: str = ""):
    """Sorted keys, and the values that differ by nature (times, hosts, rates) reduced to what
    they say."""
    if isinstance(v, dict):
        return {k: canon(v[k], k) for k in sorted(v)}
    if isinstance(v, list):
        items = [canon(x) for x in v]
        if key == "pollers":
            items.sort(key=lambda p: p.get("identity", ""))
        return items
    if key in ("updateTime", "lastAccessTime", "startTime", "heartbeatTime") and v != "0001-01-01T00:00:00Z":
        return "<time>"
    if key == "approximateBacklogAge":
        return "0s" if v == "0s" else ">0"
    if key in ("tasksAddRate", "tasksDispatchRate"):
        return ">0" if v else 0
    if key == "ownerHostName":
        return "<host>"
    return v


def norm_msg(m: str) -> str:
    """Go's protobuf errors put a space or a non-breaking space after "proto:", and one or two
    spaces between fields in its text output, depending on the build: compare them alike."""
    return re.sub(r" {2,}", " ", m.replace("proto:\u00a0", "proto: "))


async def call(coro, shape=None):
    try:
        r = await coro
    except RPCError as e:
        msg = re.sub(r"retry \([0-9a-f]+\)", "retry (<hash>)", norm_msg(e.message))
        return {"code": e.status.name, "message": msg}
    d = MessageToDict(r)
    return canon(shape(d) if shape else d)


def dtq(name: str = "", **kw) -> DescribeTaskQueueRequest:
    tq = kw.pop("tq", None)
    return DescribeTaskQueueRequest(namespace=kw.pop("namespace", ns()), task_queue=tq or TaskQueue(name=name), **kw)


async def describe(c, name: str = "", **kw):
    return await call(c.workflow_service.describe_task_queue(dtq(name, **kw)))


async def spread(c, name: str, task_type: int = WF):
    """Pollers and rate limits over the queue's 4 partitions. On the Go server a poll lands on a
    random partition and reaches the root only if it gets forwarded in time, so the union of
    pollers and the set of rates over all partitions is what is certain."""
    pollers, rates = {}, set()
    for p in [name] + [f"/_sys/{name}/{i}" for i in (1, 2, 3)]:
        d = MessageToDict(await c.workflow_service.describe_task_queue(dtq(p, task_queue_type=task_type)))
        for x in d.get("pollers", []):
            pollers[x["identity"]] = x.get("ratePerSecond")
        r = d.get("effectiveRateLimit", {})
        rates.add((r.get("requestsPerSecond", 0), r.get("rateLimitSource", "")))
    return {"pollers": dict(sorted(pollers.items())), "rates": sorted(rates)}


async def poll_wf(c, name: str, identity: str, timeout: float = 3, **kw):
    t0 = time.monotonic()
    r = await call(
        c.workflow_service.poll_workflow_task_queue(
            PollWorkflowTaskQueueRequest(
                namespace=ns(), task_queue=kw.pop("tq", None) or TaskQueue(name=name), identity=identity, **kw
            ),
            timeout=timedelta(seconds=timeout),
        )
    )
    return r, time.monotonic() - t0


async def poll_act(c, name: str, identity: str, rps=None, timeout: float = 3, **kw):
    meta = TaskQueueMetadata(max_tasks_per_second={"value": rps}) if rps is not None else None
    t0 = time.monotonic()
    r = await call(
        c.workflow_service.poll_activity_task_queue(
            PollActivityTaskQueueRequest(
                namespace=ns(), task_queue=TaskQueue(name=name), identity=identity, task_queue_metadata=meta, **kw
            ),
            timeout=timedelta(seconds=timeout),
        )
    )
    return r, time.monotonic() - t0


# ---------------- DescribeTaskQueue ----------------


async def s_describe_errors(c):
    ws = c.workflow_service
    out = {}
    out["no task queue"] = await call(ws.describe_task_queue(DescribeTaskQueueRequest(namespace=ns())))
    out["empty name"] = await describe(c, "")
    out["name too long"] = await describe(c, "x" * 256)
    out["name at limit"] = await describe(c, "x" * 255)
    out["unknown namespace"] = await describe(c, "a", namespace="nope")
    out["empty namespace"] = await describe(c, "a", namespace="")
    out["bad partition suffix"] = await describe(c, "/_sys/a/x")
    out["partition zero"] = await describe(c, "/_sys/a/0")
    out["partition without id"] = await describe(c, "/_sys/a")
    out["nested reserved prefix"] = await describe(c, "/_sys//_sys/b/1")
    out["normal name on normal queue"] = await describe(c, tq=TaskQueue(name="a", normal_name="b"))
    out["sticky with bad normal name"] = await describe(c, tq=TaskQueue(name="s", kind=STICKY, normal_name="x" * 300))
    out["sticky partition id"] = await describe(c, tq=TaskQueue(name="/_sys/s/2", kind=STICKY))
    out["worker-commands kind, workflow type"] = await describe(c, tq=TaskQueue(name="w", kind=3))
    out["worker-commands kind, nexus type"] = await describe(c, tq=TaskQueue(name="w", kind=3), task_queue_type=NEXUS)
    out["stats on a partition"] = await describe(c, "/_sys/a/2", report_stats=True)
    out["stats on a sticky queue"] = await describe(c, tq=TaskQueue(name="s", kind=STICKY), report_stats=True)
    out["enhanced on sticky"] = await describe(c, tq=TaskQueue(name="s", kind=STICKY), api_mode=1)
    out["enhanced on partition"] = await describe(c, "/_sys/a/1", api_mode=1)
    out["enhanced, normal name"] = await describe(c, tq=TaskQueue(name="a", normal_name="b"), api_mode=1)
    six = TaskQueueVersionSelection(build_ids=["a", "b", "c", "d", "e", "f"])
    out["reachability, too many build ids"] = await describe(c, "a", versions=six, report_task_reachability=True)
    out["six build ids without reachability"] = await describe(c, "a", versions=six, api_mode=1)
    return out


async def s_describe_fresh(c):
    tq = uniq("fresh")
    out = {}
    out["legacy"] = await describe(c, tq)
    out["legacy activity"] = await describe(c, tq, task_queue_type=ACT)
    out["legacy nexus"] = await describe(c, tq, task_queue_type=NEXUS)
    out["legacy other type"] = await describe(c, tq, task_queue_type=9)
    out["with stats and config"] = await describe(c, tq, report_stats=True, report_config=True)
    status = await describe(c, tq, task_queue_type=ACT, include_task_queue_status=True)
    st = status.get("taskQueueStatus", {})
    out["task queue status"] = {"rate": st.get("ratePerSecond"), "block": st.get("taskIdBlock")}
    out["partition"] = await describe(c, f"/_sys/{tq}/3")
    out["partition past the count"] = await describe(c, f"/_sys/{tq}/9")
    out["sticky"] = await describe(c, tq=TaskQueue(name=uniq("sticky"), kind=STICKY, normal_name=tq))
    out["enhanced"] = await describe(c, tq, api_mode=1, report_pollers=True, report_stats=True)
    out["enhanced, one type"] = await describe(c, uniq("fresh"), api_mode=1, task_queue_types=[ACT])
    out["enhanced, build ids"] = await describe(
        c,
        uniq("fresh"),
        api_mode=1,
        report_pollers=True,
        report_stats=True,
        versions=TaskQueueVersionSelection(build_ids=["b1", "b2"], unversioned=True),
    )
    out["enhanced, reachability"] = await describe(
        c,
        uniq("fresh"),
        api_mode=1,
        report_task_reachability=True,
        versions=TaskQueueVersionSelection(build_ids=["b1"], unversioned=True),
    )
    out["enhanced, default reachability"] = await describe(c, uniq("fresh"), api_mode=1, report_task_reachability=True)
    out["legacy ignores reachability"] = await describe(c, uniq("fresh"), report_task_reachability=True)
    out["enhanced, empty selection"] = await describe(
        c, uniq("fresh"), api_mode=1, versions=TaskQueueVersionSelection()
    )
    return out


async def s_pollers(c):
    tq = uniq("pollers")
    out = {}
    await poll_wf(c, tq, "w1")
    await poll_act(c, tq, "a1", rps=7.5)
    await poll_wf(c, tq, "")  # no identity: not recorded
    out["workflow pollers"] = await spread(c, tq)
    out["activity pollers"] = await spread(c, tq, ACT)
    out["enhanced pollers"] = await describe(c, tq, api_mode=1, report_pollers=True)
    await poll_wf(c, tq, "w2", binary_checksum="")
    out["enhanced again (cached)"] = await describe(c, tq, api_mode=1, report_pollers=True)
    out["legacy sees the new poller"] = await spread(c, tq)
    await asyncio.sleep(5.5)
    out["enhanced after the cache expired"] = await describe(c, tq, api_mode=1, report_pollers=True)
    r, _ = await poll_wf(c, tq, "short", timeout=1.5)
    out["poll with a short deadline"] = r
    r, _ = await poll_act(c, tq, "short", timeout=2)
    out["activity poll with a 2 s deadline"] = r
    r, _ = await poll_wf(c, tq, "two", timeout=2.05)
    out["poll just over 2 s"] = r
    out["short polls leave no poller"] = await spread(c, tq)
    ws = c.workflow_service

    async def raw(f, req, t):
        try:
            return MessageToDict(await f(req, timeout=timedelta(seconds=t)))
        except RPCError as e:
            return {"code": e.status.name, "message": norm_msg(e.message)}

    W, A = PollWorkflowTaskQueueRequest, PollActivityTaskQueueRequest
    pw, pa = ws.poll_workflow_task_queue, ws.poll_activity_task_queue
    q = TaskQueue(name=tq)
    out["short poll, unknown namespace"] = await raw(pw, W(namespace="nope", task_queue=q, identity="i"), 1)
    out["short poll, empty namespace"] = await raw(pa, A(namespace="", task_queue=q, identity="i"), 1)
    out["identity too long"] = await raw(pw, W(namespace=ns(), task_queue=q, identity="i" * 256), 3)
    out["identity at the limit"] = await raw(pa, A(namespace=ns(), task_queue=q, identity="i" * 255), 3)
    out["short poll, identity too long"] = await raw(pa, A(namespace=ns(), task_queue=q, identity="i" * 256), 1)
    out["identity too long, unknown namespace"] = await raw(
        pw, W(namespace="nope", task_queue=q, identity="i" * 256), 3
    )
    sticky = uniq("sticky")
    await poll_wf(c, "", "sw", tq=TaskQueue(name=sticky, kind=STICKY, normal_name=tq))
    out["sticky poller"] = await describe(c, tq=TaskQueue(name=sticky, kind=STICKY, normal_name=tq))
    return out


async def s_stats(c):
    ws = c.workflow_service
    tq = uniq("stats")
    out = {}

    async def describe(c, name, **kw):  # without pollers: on the Go server they depend on the partition a poll hit
        return await call(
            c.workflow_service.describe_task_queue(dtq(name, **kw)), lambda d: d.pop("pollers", 0) and d or d
        )

    async def start(priority=None):
        await ws.start_workflow_execution(
            StartWorkflowExecutionRequest(
                namespace=ns(),
                workflow_id=uniq("stats-wf"),
                workflow_type=WorkflowType(name="Raw"),
                task_queue=TaskQueue(name=tq),
                request_id=str(uuid.uuid4()),
                priority=priority,
            )
        )

    await start()
    await start()
    await start(Priority(priority_key=1))
    await asyncio.sleep(1)
    out["backlog"] = await describe(c, tq, report_stats=True)
    out["enhanced backlog"] = await describe(c, tq, api_mode=1, report_stats=True)
    r, _ = await poll_wf(c, tq, "p1")
    out["polled"] = "taskToken" in r
    out["right after the poll (cached)"] = await describe(c, tq, report_stats=True)
    await asyncio.sleep(5.5)
    # The Go server spreads tasks over partitions, so which one a poll gets and how fast the
    # approximate counts catch up vary: only the rates are certain.
    d = await describe(c, tq, report_stats=True)
    out["after the cache expired"] = {k: v for k, v in d.get("stats", {}).items() if k.startswith("tasks")}

    run = Run(c, "stats-act")
    await run.start()
    t = await run.poll()
    await run.complete(t.task_token, [wp.activity_cmd("a1", run.tq)])
    await asyncio.sleep(1)
    out["activity backlog"] = await describe(c, run.tq, task_queue_type=ACT, report_stats=True)
    out["workflow queue after its task"] = await describe(c, run.tq, report_stats=True)
    return out


# ---------------- ListTaskQueuePartitions ----------------


async def s_partitions(c):
    ws = c.workflow_service

    def lp(tq=None, namespace=None):
        return call(
            ws.list_task_queue_partitions(
                ListTaskQueuePartitionsRequest(namespace=ns() if namespace is None else namespace, task_queue=tq)
            )
        )

    return {
        "normal": await lp(TaskQueue(name="parts")),
        "sticky kind": await lp(TaskQueue(name="sp", kind=STICKY)),
        "server's own worker queue": await lp(TaskQueue(name="temporal-sys-per-ns-tq")),
        "partition name": await lp(TaskQueue(name="/_sys/parts/1")),
        "no task queue": await lp(None),
        "empty name": await lp(TaskQueue(name="")),
        "too long": await lp(TaskQueue(name="p" * 256)),
        "unknown namespace": await lp(TaskQueue(name="parts"), "nope"),
        "empty namespace": await lp(TaskQueue(name="parts"), ""),
    }


# ---------------- UpdateTaskQueueConfig ----------------


async def s_config(c):
    ws = c.workflow_service
    tq = uniq("cfg")

    def up(task_queue=tq, task_queue_type=ACT, namespace=None, **kw):
        return call(
            ws.update_task_queue_config(
                UpdateTaskQueueConfigRequest(
                    namespace=ns() if namespace is None else namespace,
                    task_queue=task_queue,
                    task_queue_type=task_queue_type,
                    **kw,
                )
            )
        )

    out = {}
    out["describe before"] = await describe(c, tq, task_queue_type=ACT, report_config=True)
    out["set queue rate"] = await up(
        identity="me", update_queue_rate_limit=RL(rate_limit=RateLimit(requests_per_second=10), reason="r1")
    )
    await asyncio.sleep(0.5)
    out["describe activity"] = await describe(c, tq, task_queue_type=ACT, report_config=True)
    out["describe workflow"] = await describe(c, tq, report_config=True)
    out["fairness default and weights"] = await up(
        update_fairness_key_rate_limit_default=RL(rate_limit=RateLimit(requests_per_second=2.5)),
        set_fairness_weight_overrides={"a": 2.0, "b": 0.5},
    )
    out["unset weights and rate"] = await up(
        unset_fairness_weight_overrides=["a", "zz"], update_queue_rate_limit=RL(reason="unset")
    )
    await asyncio.sleep(0.5)
    out["describe after unset"] = await describe(c, tq, task_queue_type=ACT, report_config=True)
    out["rate zero"] = await up(update_queue_rate_limit=RL(rate_limit=RateLimit(requests_per_second=0)))
    await asyncio.sleep(0.5)
    out["describe rate zero"] = await describe(c, tq, task_queue_type=ACT)
    out["rate above the system rate"] = await up(
        update_queue_rate_limit=RL(rate_limit=RateLimit(requests_per_second=5000))
    )
    await asyncio.sleep(0.5)
    out["describe above the system rate"] = await describe(c, tq, task_queue_type=ACT)
    out["rate just below"] = await up(update_queue_rate_limit=RL(rate_limit=RateLimit(requests_per_second=3999)))
    await asyncio.sleep(0.5)
    out["describe just below"] = await describe(c, tq, task_queue_type=ACT)
    await poll_act(c, tq, "ar", rps=3.0)
    out["API rate beats the worker's"] = await spread(c, tq, ACT)
    out["partition sees the config"] = await call(  # pollers depend on where the Go server put the poll
        ws.describe_task_queue(dtq(f"/_sys/{tq}/1", task_queue_type=ACT, report_config=True)),
        lambda d: {k: v for k, v in d.items() if k != "pollers"},
    )
    out["empty workflow update"] = await up(task_queue_type=WF)
    await asyncio.sleep(0.5)
    out["describe workflow after"] = await describe(c, tq, report_config=True)
    out["unspecified type"] = await up(task_queue_type=0)
    await asyncio.sleep(0.5)
    out["describe unspecified type"] = await describe(c, tq, task_queue_type=0, report_config=True)
    out["new queue, empty update"] = await up(task_queue=uniq("cfg2"))
    out["empty queue name"] = await up(task_queue="")
    out["long queue name"] = await up(task_queue="q" * 300)
    out["reason too long without a rate"] = await up(
        task_queue=uniq("cfg3"), update_queue_rate_limit=RL(reason="x" * 1001)
    )
    # Errors.
    out["workflow rate"] = await up(
        task_queue_type=WF, update_queue_rate_limit=RL(rate_limit=RateLimit(requests_per_second=1))
    )
    out["workflow fairness rate"] = await up(
        task_queue_type=WF, update_fairness_key_rate_limit_default=RL(rate_limit=RateLimit(requests_per_second=1))
    )
    out["negative rate"] = await up(update_queue_rate_limit=RL(rate_limit=RateLimit(requests_per_second=-1)))
    out["negative fairness rate"] = await up(
        update_fairness_key_rate_limit_default=RL(rate_limit=RateLimit(requests_per_second=-2), reason="x")
    )
    out["reason too long"] = await up(
        update_queue_rate_limit=RL(rate_limit=RateLimit(requests_per_second=1), reason="x" * 1001)
    )
    out["fairness reason too long"] = await up(
        update_fairness_key_rate_limit_default=RL(rate_limit=RateLimit(requests_per_second=1), reason="y" * 1001)
    )
    out["identity too long"] = await up(identity="i" * 256)
    out["empty weight key"] = await up(set_fairness_weight_overrides={"": 1})
    out["zero weight"] = await up(set_fairness_weight_overrides={"k": 0})
    out["negative weight"] = await up(set_fairness_weight_overrides={"k": -1})
    out["key too long"] = await up(set_fairness_weight_overrides={"k" * 65: 1})
    out["empty unset key"] = await up(unset_fairness_weight_overrides=[""])
    out["unset key too long"] = await up(unset_fairness_weight_overrides=["u" * 65])
    out["key set and unset"] = await up(set_fairness_weight_overrides={"k": 1}, unset_fairness_weight_overrides=["k"])
    out["too many overrides"] = await up(unset_fairness_weight_overrides=[f"k{i}" for i in range(1001)])
    out["partition name"] = await up(task_queue="/_sys/cfg/1")
    out["unknown namespace"] = await up(namespace="nope")
    out["empty namespace"] = await up(namespace="")
    await asyncio.sleep(0.5)
    out["describe at the end"] = await describe(c, tq, task_queue_type=ACT, report_config=True)
    return out


async def s_config_time(c):
    """Update times come from the queue's clock: later updates never go back in time."""
    ws = c.workflow_service
    tq = uniq("clock")
    times = []
    for i in range(3):
        r = await ws.update_task_queue_config(
            UpdateTaskQueueConfigRequest(
                namespace=ns(),
                task_queue=tq,
                task_queue_type=ACT,
                update_queue_rate_limit=RL(rate_limit=RateLimit(requests_per_second=i + 1)),
            )
        )
        t = r.config.queue_rate_limit.metadata.update_time
        times.append((t.seconds, t.nanos))
    return {
        "non-decreasing": times == sorted(times),
        "millisecond precision": all(n % 1_000_000 == 0 for _, n in times),
    }


# ---------------- workers ----------------


def hb(key, **kw):
    return WorkerHeartbeat(worker_instance_key=key, **kw)


async def s_workers(c):
    ws = c.workflow_service
    out = {}

    def rec(*hbs, namespace=None):
        return call(
            ws.record_worker_heartbeat(
                RecordWorkerHeartbeatRequest(
                    namespace=ns() if namespace is None else namespace, identity="id", worker_heartbeat=list(hbs)
                )
            )
        )

    def lw(**kw):
        sort = kw.get("page_size", 0) == 0 and not kw.get("next_page_token")

        def shape(d):
            if sort:  # the Go server lists in map order
                for k in ("workers", "workersInfo"):
                    if k in d:
                        d[k].sort(key=lambda w: json.dumps(w, sort_keys=True))
            return d

        kw.setdefault("namespace", ns())
        return call(ws.list_workers(ListWorkersRequest(**kw)), shape)

    def count(query="", system=False):
        return call(ws.count_workers(CountWorkersRequest(namespace=ns(), query=query, include_system_workers=system)))

    out["empty list"] = await lw()
    out["empty list, bad token"] = await lw(page_size=1, next_page_token=b"garbage")
    out["empty list, bad query"] = await lw(query="TaskQueue =")
    out["heartbeat"] = await rec(
        hb(
            "k1",
            worker_identity="w1",
            task_queue="tqa",
            sdk_name="py",
            sdk_version="1.0",
            status=1,
            host_info=WorkerHostInfo(host_name="h1", process_id="42", worker_grouping_key="g"),
            start_time={"seconds": 1700000000},
            heartbeat_time={"seconds": 1800000000},
            plugins=[],
        ),
        hb(
            "k2",
            worker_identity="w2",
            task_queue="tqb",
            status=2,
            deployment_version=WorkerDeploymentVersion(deployment_name="dep", build_id="b7"),
        ),
        hb("k3", task_queue="temporal-sys-per-ns-tq"),
        hb(""),
    )
    out["heartbeat, nothing in it"] = await rec()
    out["heartbeat, unknown namespace"] = await rec(namespace="nope")
    out["heartbeat, empty namespace"] = await rec(namespace="")
    out["list"] = await lw()
    out["list with system workers"] = await lw(include_system_workers=True)
    out["page 1"] = await lw(page_size=2)
    tok = (await ws.list_workers(ListWorkersRequest(namespace=ns(), page_size=2))).next_page_token
    out["page token"] = tok.decode()
    out["page 2"] = await lw(page_size=2, next_page_token=tok)
    out["page after k1"] = await lw(page_size=1, next_page_token=b'{"l":"k1"}')
    out["rest after k1"] = await lw(next_page_token=b'{"l":"k1"}')
    out["page after the last"] = await lw(page_size=1, next_page_token=b'{"l":"k9"}')
    out["null token"] = await lw(page_size=5, next_page_token=b"null")
    out["bad token"] = await lw(page_size=1, next_page_token=b"garbage")
    out["array token"] = await lw(page_size=1, next_page_token=b"[1]")
    out["negative page size"] = await lw(page_size=-1)
    queries = [
        "TaskQueue = 'tqa'",
        "TaskQueue starts_with 'tq'",
        "TaskQueue not starts_with 'tqa'",
        "Status = 'Running'",
        "WorkerStatus = 'ShuttingDown'",
        "Status = 'WORKER_STATUS_RUNNING'",
        "`Status` = 'Running'",
        'TaskQueue = "tqb"',
        "TaskQueue <> 'x' and (SdkName = 'py' or HostName = 'zz')",
        "DeploymentName = 'dep' AND BuildId = 'b7'",
        "WorkerIdentity != 'w1'",
        "WorkerInstanceKey = 'k2'",
        "SdkVersion = '1.0' && SdkName = 'py'",
        "HostName IS NULL",
        "HostName is not null",
        "StartTime IS NULL OR WorkerIdentity != 'w1'",
        "StartTime = '2023-11-14T22:13:20Z'",
        "StartTime >= 1700000000000000000",
        "StartTime < 1700000000000000000",
        "StartTime between '2023-01-01T00:00:00Z' and '2024-01-01T00:00:00Z'",
        "StartTime not between '2020-01-01T00:00:00Z' and '2021-01-01T00:00:00Z'",
        "HeartbeatTime > '2026-01-01T00:00:00Z'",
        "HeartbeatTime < '2030-01-01T00:00:00+02:00'",
        "HeartbeatTime <= '2027-01-15T08:00:00.5Z'",
        "HeartbeatTime > 'yesterday'",
        "HeartbeatTime is null",
        "taskqueue = 'tqa'",
        "Foo = 'x'",
        "Foo = 'x' OR TaskQueue = 'tqa'",
        "TaskQueue = 'tqa' OR Foo = 'x'",
        "NOT TaskQueue = 'x'",
        "TaskQueue > 'x'",
        "TaskQueue = ''",
        "TaskQueue = 1",
        "TaskQueue in ('tqa')",
        "TaskQueue like 'tq%'",
        "TaskQueue IS TRUE",
        "TaskQueue",
        "1 = 1",
        "TaskQueue = 'tqa' order by TaskQueue",
        "TaskQueue = 'tqa' group by x",
        "TaskQueue = 'tqa';",
        # Errors.
        "TaskQueue =",
        "bad bad",
        "TaskQueue = 'tqa' AND",
        "(TaskQueue = 'tqa'",
        "TaskQueue = 'tqa",
        "TaskQueue == 'tqa'",
        "TaskQueue = 'a' ; drop",
        "TaskQueue = 'x' limit 1",
        "   ",
        "where TaskQueue = 'x'",
        "select x",
        "TaskQueue = [x]",
        "select = 'x'",
        "TaskQueue = 'a' and order = 'b'",
        # The Go parser's limits.
        "(" * 199 + "TaskQueue = 'tqa'" + ")" * 199,
        "(" * 200 + "TaskQueue = 'tqa'" + ")" * 200,
        "not " * 199 + "TaskQueue = 'x'",
        "not " * 200 + "TaskQueue = 'x'",
        " and ".join(["TaskQueue = 'tqa'"] * 995),
        " and ".join(["TaskQueue = 'tqa'"] * 996),
        " or ".join(["Foo = 'x'"] * 2000),
        "-" * 30 + "1 = TaskQueue",
        "TaskQueue = 'tqa' -- a comment",
        "TaskQueue = 'tqa' /* a comment */ and SdkName = 'py'",
        "TaskQueue = 'tqa' /* unterminated",
        "f(f(f(TaskQueue)))",
    ]
    for q in queries:
        name = q if len(q) < 80 else f"{q[:40]}... ({len(q)} chars)"
        out[f"query {name!r}"] = await count(q)
    big = " AND ".join(["TaskQueue = 'tqa'"] * 100_000)
    out["query with 100000 terms"] = await count(big)
    out["count all"] = await count()
    out["count with system workers"] = await count(system=True)
    out["list with a query"] = await lw(query="TaskQueue starts_with 'tq'", include_system_workers=True)
    out["list, page with a query"] = await lw(query="TaskQueue != 'none'", page_size=1)
    out["describe"] = await call(ws.describe_worker(DescribeWorkerRequest(namespace=ns(), worker_instance_key="k1")))
    out["describe empty key"] = await call(
        ws.describe_worker(DescribeWorkerRequest(namespace=ns(), worker_instance_key=""))
    )
    out["describe unknown"] = await call(
        ws.describe_worker(DescribeWorkerRequest(namespace=ns(), worker_instance_key="zz"))
    )
    out["describe, unknown namespace"] = await call(
        ws.describe_worker(DescribeWorkerRequest(namespace="nope", worker_instance_key="k1"))
    )
    out["update"] = await rec(hb("k1", worker_identity="w1b", task_queue="tqa", status=1))
    out["describe after update"] = await call(
        ws.describe_worker(DescribeWorkerRequest(namespace=ns(), worker_instance_key="k1"))
    )
    out["shutdown heartbeat"] = await rec(hb("k2", status=3), hb("never-seen", status=3))
    out["list after shutdown"] = await lw()
    out["shutdown worker with heartbeat"] = await call(
        ws.shutdown_worker(ShutdownWorkerRequest(namespace=ns(), worker_heartbeat=hb("k1", status=3)))
    )
    out["shutdown worker with a running heartbeat"] = await call(
        ws.shutdown_worker(ShutdownWorkerRequest(namespace=ns(), worker_heartbeat=hb("k5", task_queue="tq5", status=1)))
    )
    out["list at the end"] = await lw(include_system_workers=True)
    out["describe removed"] = await call(
        ws.describe_worker(DescribeWorkerRequest(namespace=ns(), worker_instance_key="k1"))
    )
    return out


async def s_other_namespace(c):
    """A namespace that never got a heartbeat, then deprecated: worker and task queue calls still work."""
    ws = c.workflow_service
    other = await ready_namespace(c)
    nid = (await ws.describe_namespace(DescribeNamespaceRequest(namespace=other))).namespace_info.id
    out = {}

    def fix(d):
        if "message" in d:
            d["message"] = d["message"].replace(nid, "<id>")
        return d

    out["describe worker, no heartbeat yet"] = fix(
        await call(ws.describe_worker(DescribeWorkerRequest(namespace=other, worker_instance_key="k")))
    )
    out["empty heartbeat"] = await call(ws.record_worker_heartbeat(RecordWorkerHeartbeatRequest(namespace=other)))
    out["describe worker after an empty heartbeat"] = await call(
        ws.describe_worker(DescribeWorkerRequest(namespace=other, worker_instance_key="k"))
    )
    out["deprecate"] = await call(
        ws.update_namespace(UpdateNamespaceRequest(namespace=other, update_info=UpdateNamespaceInfo(state=2))),
        lambda d: d["namespaceInfo"]["state"],
    )
    await asyncio.sleep(1)
    out["heartbeat, deprecated"] = await call(
        ws.record_worker_heartbeat(RecordWorkerHeartbeatRequest(namespace=other, worker_heartbeat=[hb("d1")]))
    )
    out["list, deprecated"] = await call(ws.list_workers(ListWorkersRequest(namespace=other)))
    out["describe tq, deprecated"] = await describe(c, "x", namespace=other)
    out["update config, deprecated"] = await call(
        ws.update_task_queue_config(UpdateTaskQueueConfigRequest(namespace=other, task_queue="x", task_queue_type=ACT))
    )
    out["workers are per namespace"] = await call(
        ws.describe_worker(DescribeWorkerRequest(namespace=ns(), worker_instance_key="d1"))
    )
    return out


async def s_shutdown(c):
    ws = c.workflow_service
    tq = uniq("shut")
    out = {}
    # Shut-down worker keys are remembered server-wide for 30 s: make them unique to this run.
    k1, k2, k3, k4, k6 = (uniq(f"wk{i}") for i in (1, 2, 3, 4, 6))
    long_poll = asyncio.create_task(poll_wf(c, tq, "sw1", timeout=20, worker_instance_key=k1))
    other = asyncio.create_task(poll_act(c, tq, "sw2", timeout=6, worker_instance_key=k2))
    await asyncio.sleep(1.5)
    out["shutdown"] = await call(
        ws.shutdown_worker(
            ShutdownWorkerRequest(namespace=ns(), worker_instance_key=k1, task_queue=tq, identity="sw1", reason="bye")
        )
    )
    r, took = await long_poll
    out["poll of the shut-down worker"] = {"response": r, "ended early": took < 10}
    out["pollers after"] = await spread(c, tq)
    r, took = await poll_wf(c, tq, "sw1", timeout=5, worker_instance_key=k1)
    out["new poll from the shut-down worker"] = {"response": r, "immediate": took < 1}
    out["still no poller"] = await spread(c, tq)
    r, took = await other
    out["other worker's poll"] = {"response": r, "waited": took > 3}
    out["activity pollers"] = await spread(c, tq, ACT)

    # Without a task queue, nothing is cancelled.
    tq2 = uniq("shut2")
    p = asyncio.create_task(poll_wf(c, tq2, "sw3", timeout=5, worker_instance_key=k3))
    await asyncio.sleep(1)
    out["shutdown without task queue"] = await call(
        ws.shutdown_worker(ShutdownWorkerRequest(namespace=ns(), worker_instance_key=k3, identity="sw3"))
    )
    r, took = await p
    out["poll kept waiting"] = took > 3
    out["poller kept"] = await spread(c, tq2)

    # Only the given types.
    tq3 = uniq("shut3")
    await poll_wf(c, tq3, "sw4", worker_instance_key=k4)
    await poll_act(c, tq3, "sw4", worker_instance_key=k4)
    out["shutdown, activity only"] = await call(
        ws.shutdown_worker(
            ShutdownWorkerRequest(
                namespace=ns(), worker_instance_key=k4, task_queue=tq3, identity="sw4", task_queue_types=[ACT]
            )
        )
    )
    out["workflow poller kept"] = await spread(c, tq3)
    out["activity poller gone"] = await spread(c, tq3, ACT)

    # The sticky queue is unloaded: its pollers are forgotten.
    sticky = uniq("sticky")
    sq = TaskQueue(name=sticky, kind=STICKY, normal_name=tq3)
    await poll_wf(c, "", "sw5", tq=sq)
    out["sticky poller"] = await describe(c, tq=sq)
    out["shutdown with sticky queue"] = await call(
        ws.shutdown_worker(ShutdownWorkerRequest(namespace=ns(), sticky_task_queue=sticky, identity="sw5"))
    )
    out["sticky poller gone"] = await describe(c, tq=sq)
    out["shutdown, empty"] = await call(ws.shutdown_worker(ShutdownWorkerRequest(namespace=ns())))
    out["shutdown, partition name"] = await call(
        ws.shutdown_worker(ShutdownWorkerRequest(namespace=ns(), worker_instance_key=k6, task_queue="/_sys/x/1"))
    )
    out["shutdown, unknown namespace"] = await call(ws.shutdown_worker(ShutdownWorkerRequest(namespace="nope")))
    out["shutdown, empty namespace"] = await call(ws.shutdown_worker(ShutdownWorkerRequest(namespace="")))
    return out


async def s_disabled(c):
    ws = c.workflow_service
    wid = WorkflowExecution(workflow_id="x")
    out = {}
    for name, f, req in [
        ("fetch worker config", ws.fetch_worker_config, FetchWorkerConfigRequest),
        ("update worker config", ws.update_worker_config, UpdateWorkerConfigRequest),
    ]:
        out[name] = await call(f(req(namespace=ns(), identity="me")))
        out[f"{name}, unknown namespace"] = await call(f(req(namespace="nope")))
        out[f"{name}, empty namespace"] = await call(f(req(namespace="")))
    ts = ws.poll_workflow_execution_time_skipping
    R = PollWorkflowExecutionTimeSkippingRequest
    out["time skipping"] = await call(ts(R(namespace=ns(), workflow_execution=wid, fast_forward_id="f")))
    out["time skipping, no execution"] = await call(ts(R(namespace=ns())))
    out["time skipping, no workflow id"] = await call(ts(R(namespace=ns(), workflow_execution=WorkflowExecution())))
    out["time skipping, run id"] = await call(
        ts(R(namespace=ns(), workflow_execution=WorkflowExecution(workflow_id="x", run_id="y")))
    )
    out["time skipping, unknown namespace"] = await call(ts(R(namespace="nope", workflow_execution=wid)))
    out["time skipping, empty namespace"] = await call(ts(R(namespace="", workflow_execution=wid)))
    out["list workers, empty namespace"] = await call(ws.list_workers(ListWorkersRequest()))
    out["count workers, empty namespace"] = await call(ws.count_workers(CountWorkersRequest()))
    out["count workers, unknown namespace"] = await call(ws.count_workers(CountWorkersRequest(namespace="nope")))
    out["describe worker, empty namespace"] = await call(ws.describe_worker(DescribeWorkerRequest()))
    return out


SCENARIOS = [
    s_describe_errors,
    s_describe_fresh,
    s_pollers,
    s_stats,
    s_partitions,
    s_config,
    s_config_time,
    s_workers,
    s_other_namespace,
    s_shutdown,
    s_disabled,
]


async def main(addr: str) -> None:
    c = await Client.connect(addr)
    wp.NS = await ready_namespace(c)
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
