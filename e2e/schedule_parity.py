"""Schedule parity check: create, describe, update, patch, delete, list and count schedules, list
their matching times, and watch what the scheduler starts (intervals, triggers, backfills,
overlap policies, pause, remaining actions, pause on failure), driven with raw API calls and
printed as JSON so the Go Temporal server and rustify-temporal can be compared.

Times that depend on when the check runs are compared by their shape (spacing, alignment,
counts); triggers and backfills use fixed times so their workflow ids are exact.

Usage: python e2e/schedule_parity.py HOST:PORT
"""

import asyncio
import itertools
import json
import re
import sys
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

from google.protobuf.duration_pb2 import Duration
from google.protobuf.json_format import MessageToDict
from google.protobuf.timestamp_pb2 import Timestamp
from temporalio.api.command.v1 import Command, FailWorkflowExecutionCommandAttributes
from temporalio.api.common.v1 import Memo, Payload, Payloads, WorkflowExecution, WorkflowType
from temporalio.api.enums.v1 import CommandType, ScheduleOverlapPolicy, WorkflowIdReusePolicy
from temporalio.api.failure.v1 import Failure
from temporalio.api.schedule.v1 import (
    BackfillRequest,
    CalendarSpec,
    IntervalSpec,
    Range,
    Schedule,
    ScheduleAction,
    SchedulePatch,
    SchedulePolicies,
    ScheduleSpec,
    ScheduleState,
    StructuredCalendarSpec,
    TriggerImmediatelyRequest,
)
from temporalio.api.taskqueue.v1 import TaskQueue
from temporalio.api.workflow.v1 import NewWorkflowExecutionInfo
from temporalio.api.workflowservice.v1 import (
    CountSchedulesRequest,
    CreateScheduleRequest,
    DeleteScheduleRequest,
    DescribeScheduleRequest,
    DescribeWorkflowExecutionRequest,
    GetWorkflowExecutionHistoryRequest,
    ListScheduleMatchingTimesRequest,
    ListSchedulesRequest,
    PatchScheduleRequest,
    PollWorkflowTaskQueueRequest,
    RespondWorkflowTaskCompletedRequest,
    TerminateWorkflowExecutionRequest,
    UpdateScheduleRequest,
)
from temporalio.client import Client
from temporalio.service import RPCError

sys.path.insert(0, str(Path(__file__).parent))
import wft_parity as wp
from wft_parity import complete_cmd, ready_namespace

OP = ScheduleOverlapPolicy
NS = "default"
T0 = datetime(2024, 1, 1, tzinfo=UTC)


def secs(s: float) -> Duration:
    d = Duration()
    d.FromTimedelta(timedelta(seconds=s))
    return d


def ts(t: datetime) -> Timestamp:
    x = Timestamp()
    x.FromDatetime(t)
    return x


def iso(t: Timestamp) -> str:
    return t.ToDatetime().replace(tzinfo=UTC).isoformat()


def payloads(text: str) -> Payloads:
    return Payloads(payloads=[Payload(metadata={"encoding": b"json/plain"}, data=json.dumps(text).encode())])


def memo(**kv) -> Memo:
    return Memo(
        fields={k: Payload(metadata={"encoding": b"json/plain"}, data=json.dumps(v).encode()) for k, v in kv.items()}
    )


class Sched:
    def __init__(self, c: Client, name: str):
        self.ws = c.workflow_service
        self.id = f"sch-{name}-{uuid.uuid4().hex[:6]}"
        self.wid = f"wf-{name}"
        self.tq = f"tq-{self.id}"

    def norm(self, s: str) -> str:
        # Go's protobuf errors use a space or a non-breaking space after "proto:", per build.
        # Its text output also puts one or two spaces between fields, per build.
        s = s.replace(self.id, "<sid>").replace(NS, "<ns>").replace("proto:\u00a0", "proto: ")
        s = re.sub(r" {2,}", " ", s)
        return re.sub(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", "<uuid>", s)

    def action(self, **kw) -> ScheduleAction:
        info = NewWorkflowExecutionInfo(
            workflow_id=self.wid,
            workflow_type=WorkflowType(name="Scheduled"),
            task_queue=TaskQueue(name=self.tq),
            input=payloads("hello"),
            workflow_task_timeout=secs(10),
        )
        for k, v in kw.items():
            if isinstance(v, (int, str, bool)):
                setattr(info, k, v)
            else:
                getattr(info, k).CopyFrom(v)
        return ScheduleAction(start_workflow=info)

    def schedule(self, spec: ScheduleSpec | None = None, paused: bool = False, policies=None, state=None, **akw):
        st = state or ScheduleState(paused=paused)
        return Schedule(
            spec=spec or ScheduleSpec(interval=[IntervalSpec(interval=secs(3600))]),
            action=self.action(**akw),
            policies=policies,
            state=st,
        )

    async def create(self, schedule=None, request_id: str | None = None, sid: str | None = None, **kw) -> dict:
        try:
            r = await self.ws.create_schedule(
                CreateScheduleRequest(
                    namespace=kw.pop("namespace", NS),
                    schedule_id=self.id if sid is None else sid,
                    schedule=schedule if schedule is not None else self.schedule(),
                    identity="parity",
                    request_id=str(uuid.uuid4()) if request_id is None else request_id,
                    **kw,
                )
            )
            return {"code": "OK", "token": r.conflict_token.hex()}
        except RPCError as e:
            return self.err(e)

    def err(self, e: RPCError) -> dict:
        return {"code": e.status.name, "message": self.norm(e.message)}

    async def describe(self, sid: str | None = None):
        return await self.ws.describe_schedule(DescribeScheduleRequest(namespace=NS, schedule_id=sid or self.id))

    async def describe_code(self) -> dict:
        try:
            await self.describe()
            return {"code": "OK"}
        except RPCError as e:
            return self.err(e)

    async def patch(self, **kw) -> dict:
        try:
            await self.ws.patch_schedule(
                PatchScheduleRequest(
                    namespace=NS,
                    schedule_id=kw.pop("sid", self.id),
                    patch=SchedulePatch(**kw),
                    identity="parity",
                    request_id=str(uuid.uuid4()),
                )
            )
            return {"code": "OK"}
        except RPCError as e:
            return self.err(e)

    async def update(self, schedule, token: bytes = b"", **kw) -> dict:
        try:
            await self.ws.update_schedule(
                UpdateScheduleRequest(
                    namespace=NS,
                    schedule_id=kw.pop("sid", self.id),
                    schedule=schedule,
                    conflict_token=token,
                    identity="parity",
                    request_id=str(uuid.uuid4()),
                    **kw,
                )
            )
            return {"code": "OK"}
        except RPCError as e:
            return self.err(e)

    async def delete(self) -> dict:
        try:
            await self.ws.delete_schedule(DeleteScheduleRequest(namespace=NS, schedule_id=self.id, identity="parity"))
            return {"code": "OK"}
        except RPCError as e:
            return self.err(e)

    async def trigger(self, at: datetime | None = None, policy: int = 0) -> dict:
        t = TriggerImmediatelyRequest(overlap_policy=policy)
        if at is not None:
            t.scheduled_time.CopyFrom(ts(at))
        return await self.patch(trigger_immediately=t)

    async def backfill(self, start: datetime, end: datetime, policy: int = 0) -> dict:
        return await self.patch(
            backfill_request=[BackfillRequest(start_time=ts(start), end_time=ts(end), overlap_policy=policy)]
        )

    async def wait(self, cond, timeout: float = 20):
        """Describe until `cond(describe)` holds; returns the last describe."""
        d = None
        for _ in range(int(timeout * 5)):
            d = await self.describe()
            if cond(d):
                return d
            await asyncio.sleep(0.2)
        return d

    def info(self, d) -> dict:
        i = d.info
        return {
            "actions": i.action_count,
            "missed": i.missed_catchup_window,
            "skipped": i.overlap_skipped,
            "dropped": i.buffer_dropped,
            "buffer": i.buffer_size,
            "running": sorted(self.short(r.workflow_id) for r in i.running_workflows),
            "recent": [
                {"wid": self.short(a.start_workflow_result.workflow_id), "status": a.start_workflow_status}
                for a in i.recent_actions
            ],
            "paused": d.schedule.state.paused,
            "notes": self.norm(d.schedule.state.notes),
            "token": d.conflict_token.hex(),
            "invalid": i.invalid_schedule_error,
        }

    def short(self, wid: str) -> str:
        return wid.replace(self.wid, "<wid>")

    def untimed(self, d) -> dict:
        """info() with the wall-clock times in workflow ids blanked out."""
        return json.loads(re.sub(r"<wid>-[0-9T:Z-]+", "<wid>-<time>", json.dumps(self.info(d))))

    async def wf(self, wid: str) -> dict:
        try:
            d = await self.ws.describe_workflow_execution(
                DescribeWorkflowExecutionRequest(namespace=NS, execution=WorkflowExecution(workflow_id=wid))
            )
        except RPCError as e:
            return self.err(e)
        i = d.workflow_execution_info
        h = await self.ws.get_workflow_execution_history(
            GetWorkflowExecutionHistoryRequest(namespace=NS, execution=WorkflowExecution(workflow_id=wid))
        )
        a = h.history.events[0].workflow_execution_started_event_attributes
        sa = {k: json.loads(v.data) for k, v in i.search_attributes.indexed_fields.items()}
        return {
            "status": i.status,
            "type": i.type.name,
            "task_queue": i.task_queue.replace(self.tq, "<tq>"),
            "search_attributes": {k: self.norm(str(v)) for k, v in sorted(sa.items())},
            "memo": sorted(i.memo.fields),
            "input": [p.data.decode() for p in a.input.payloads],
            "identity": self.norm(a.identity),
            "last_completion_result": [p.data.decode() for p in a.last_completion_result.payloads],
            "continued_failure": a.continued_failure.message,
            "events": [e.event_type for e in h.history.events],
        }

    async def terminate(self, wid: str) -> str:
        try:
            await self.ws.terminate_workflow_execution(
                TerminateWorkflowExecutionRequest(
                    namespace=NS, workflow_execution=WorkflowExecution(workflow_id=wid), reason="parity"
                )
            )
            return "OK"
        except RPCError as e:
            return e.status.name

    async def close_next(self, commands) -> str:
        """Poll this schedule's task queue for a workflow task and complete it with `commands`."""
        t = await self.ws.poll_workflow_task_queue(
            PollWorkflowTaskQueueRequest(namespace=NS, task_queue=TaskQueue(name=self.tq), identity="parity"),
            timeout=timedelta(seconds=20),
        )
        if not t.task_token:
            return "no task"
        await self.ws.respond_workflow_task_completed(
            RespondWorkflowTaskCompletedRequest(
                namespace=NS, task_token=t.task_token, commands=commands, identity="parity"
            )
        )
        return self.short(t.workflow_execution.workflow_id)


def wid_at(t: datetime) -> str:
    return "<wid>-" + t.strftime("%Y-%m-%dT%H:%M:%SZ")


def spec_dict(spec) -> dict:
    return MessageToDict(spec, preserving_proto_field_name=True)


def deltas(times) -> list:
    secs_ = [t.seconds for t in times]
    return [b - a for a, b in itertools.pairwise(secs_)]


# ---------------------------------------------------------------- scenarios


async def s_create_describe(c):
    s = Sched(c, "describe")
    out = {"create": await s.create(s.schedule(), memo=memo(team="core"))}
    d = await s.describe()
    out["schedule"] = {
        "spec": spec_dict(d.schedule.spec),
        "policies": spec_dict(d.schedule.policies),
        "state": spec_dict(d.schedule.state),
        "action": s.norm(json.dumps(spec_dict(d.schedule.action), sort_keys=True)),
    }
    out["info"] = s.info(d)
    out["future times"] = {
        "count": len(d.info.future_action_times),
        "spacing": set(deltas(d.info.future_action_times)) == {3600},
    }
    out["aligned to the hour"] = all(t.seconds % 3600 == 0 for t in d.info.future_action_times)
    out["create time set"] = d.info.HasField("create_time")
    out["update time set"] = d.info.HasField("update_time")
    out["memo"] = sorted(d.memo.fields)
    out["search attributes"] = sorted(d.search_attributes.indexed_fields)
    out["same request id again"] = await s.create(s.schedule(), request_id="dup")
    s2 = Sched(c, "describe2")
    out["dedupe first"] = await s2.create(s2.schedule(), request_id="same-req")
    out["dedupe second"] = await s2.create(s2.schedule(), request_id="same-req")
    out["unknown schedule"] = await (Sched(c, "nobody")).describe_code()
    return out


async def s_create_errors(c):
    s = Sched(c, "errors")
    out = {}
    out["no request id"] = await s.create(request_id="")
    out["long request id"] = await s.create(request_id="r" * 256)
    out["long schedule id"] = await s.create(sid="x" * 240)
    out["empty schedule id"] = await s.create(sid="")
    bad_specs = {
        "cron fields": ScheduleSpec(cron_string=["* * *"]),
        "cron range": ScheduleSpec(cron_string=["61 * * * *"]),
        "cron slashes": ScheduleSpec(cron_string=["1/2/3 * * * *"]),
        "cron step": ScheduleSpec(cron_string=["*/0 * * * *"]),
        "cron dashes": ScheduleSpec(cron_string=["1-2-3 * * * *"]),
        "cron bad word": ScheduleSpec(cron_string=["* * * * fun"]),
        "cron every": ScheduleSpec(cron_string=["@every"]),
        "cron every bad": ScheduleSpec(cron_string=["@every 5x"]),
        "cron tz only": ScheduleSpec(cron_string=["TZ=UTC"]),
        "cron tz conflict": ScheduleSpec(cron_string=["TZ=UTC * * * * *", "TZ=Asia/Tokyo * * * * *"]),
        "cron tz vs spec": ScheduleSpec(cron_string=["TZ=UTC * * * * *"], timezone_name="Asia/Tokyo"),
        "calendar hour": ScheduleSpec(calendar=[CalendarSpec(hour="25")]),
        "calendar month": ScheduleSpec(calendar=[CalendarSpec(month="smarch")]),
        "calendar two errors": ScheduleSpec(calendar=[CalendarSpec(hour="25", minute="99")]),
        "structured range": ScheduleSpec(structured_calendar=[StructuredCalendarSpec(hour=[Range(start=30)])]),
        "structured end": ScheduleSpec(
            structured_calendar=[
                StructuredCalendarSpec(minute=[Range(start=10, end=5)], day_of_week=[Range(start=0, step=-1)])
            ]
        ),
        "comment too long": ScheduleSpec(structured_calendar=[StructuredCalendarSpec(comment="c" * 201)]),
        "interval small": ScheduleSpec(interval=[IntervalSpec(interval=secs(0.5))]),
        "interval phase": ScheduleSpec(interval=[IntervalSpec(interval=secs(60), phase=secs(60))]),
        "unknown tz": ScheduleSpec(interval=[IntervalSpec(interval=secs(60))], timezone_name="Mars/Olympus"),
        "bad interval duration": ScheduleSpec(
            interval=[IntervalSpec(interval=Duration(seconds=60, nanos=2_000_000_000))]
        ),
        "bad phase duration": ScheduleSpec(
            interval=[IntervalSpec(interval=secs(60), phase=Duration(seconds=-1, nanos=5))]
        ),
        "bad start time": ScheduleSpec(
            interval=[IntervalSpec(interval=secs(60))], start_time=Timestamp(seconds=-70000000000)
        ),
    }
    for name, spec in bad_specs.items():
        out[name] = await s.create(s.schedule(spec))
    out["negative remaining"] = await s.create(
        s.schedule(state=ScheduleState(limited_actions=True, remaining_actions=-1))
    )
    out["bad overlap policy"] = await s.create(s.schedule(policies=SchedulePolicies(overlap_policy=99)))
    out["cron in action"] = await s.create(s.schedule(cron_schedule="* * * * *"))
    out["reuse policy"] = await s.create(
        s.schedule(workflow_id_reuse_policy=WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE)
    )
    out["allow duplicate ok"] = await Sched(c, "allowdup").create(
        s.schedule(workflow_id_reuse_policy=WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE)
    )
    sch = s.schedule()
    sch.action.start_workflow.ClearField("workflow_type")
    out["no workflow type"] = await s.create(sch)
    sch = s.schedule()
    sch.action.start_workflow.ClearField("task_queue")
    out["no task queue"] = await s.create(sch)
    sch = s.schedule()
    sch.action.start_workflow.task_queue.name = ""
    out["empty task queue"] = await s.create(sch)
    sch = s.schedule()
    sch.action.start_workflow.task_queue.name = "/_sys/foo"
    out["reserved task queue"] = await s.create(sch)
    sch = s.schedule()
    sch.action.start_workflow.workflow_id = "w" * 240
    out["long workflow id"] = await s.create(sch)
    out["unknown namespace"] = await s.create(namespace="no-such-namespace")
    out["no action ok"] = await Sched(c, "noaction").create(
        Schedule(spec=ScheduleSpec(interval=[IntervalSpec(interval=secs(60))]))
    )
    bad_trigger = SchedulePatch(trigger_immediately=TriggerImmediatelyRequest(overlap_policy=42))
    out["bad initial trigger policy"] = await s.create(initial_patch=bad_trigger)
    bad_bf = SchedulePatch(backfill_request=[BackfillRequest(start_time=Timestamp(seconds=10**12), end_time=ts(T0))])
    out["bad initial backfill time"] = await s.create(initial_patch=bad_bf)
    out["create"] = await s.create()
    out["create again"] = await s.create()
    return out


async def s_spec_canonical(c):
    s = Sched(c, "canon")
    spec = ScheduleSpec(
        calendar=[
            CalendarSpec(hour="9-17/2", day_of_week="mon-fri", comment="work"),
            CalendarSpec(month="jan,jul", day_of_month="1"),
        ],
        cron_string=["@hourly", "0 12 * * 1-7", "15,45 3 * * sun # note", "@every 90m/15m", "0 0 29 2 * 2028"],
        exclude_calendar=[CalendarSpec(hour="12", day_of_week="3-7/2")],
        interval=[IntervalSpec(interval=secs(7200), phase=secs(600))],
        timezone_name="America/New_York",
    )
    out = {"create": await s.create(s.schedule(spec, paused=True))}
    d = await s.describe()
    out["spec"] = spec_dict(d.schedule.spec)
    out["matching times"] = await matching(s, T0, T0 + timedelta(days=2))
    out["matching leap day"] = await matching(s, datetime(2028, 2, 28, tzinfo=UTC), datetime(2028, 3, 1, tzinfo=UTC))
    # DST in New York: 2024-03-10 (02:xx skipped) and 2024-11-03 (01:xx repeated).
    s2 = Sched(c, "dst")
    dst = ScheduleSpec(calendar=[CalendarSpec(hour="*", minute="30")], timezone_name="America/New_York")
    out["dst create"] = await s2.create(s2.schedule(dst, paused=True))
    out["dst spring"] = await matching(s2, datetime(2024, 3, 10, 5, tzinfo=UTC), datetime(2024, 3, 10, 9, tzinfo=UTC))
    out["dst fall"] = await matching(s2, datetime(2024, 11, 3, 4, tzinfo=UTC), datetime(2024, 11, 3, 8, tzinfo=UTC))
    # Start and end time bound the matches; cron with a time zone.
    s3 = Sched(c, "bounds")
    bounded = ScheduleSpec(
        cron_string=["TZ=Asia/Kolkata 0 */6 * * *"],
        start_time=ts(T0 + timedelta(hours=7)),
        end_time=ts(T0 + timedelta(days=1, hours=7)),
    )
    out["bounds create"] = await s3.create(s3.schedule(bounded, paused=True))
    out["bounds spec"] = spec_dict((await s3.describe()).schedule.spec)
    out["bounds matching"] = await matching(s3, T0, T0 + timedelta(days=3))
    # Jitter: within the jitter and before the next time; deterministic for the same schedule.
    s4 = Sched(c, "jitter")
    jit = ScheduleSpec(interval=[IntervalSpec(interval=secs(60))], jitter=secs(30))
    out["jitter create"] = await s4.create(s4.schedule(jit, paused=True))
    m1 = await s4.ws.list_schedule_matching_times(
        ListScheduleMatchingTimesRequest(
            namespace=NS, schedule_id=s4.id, start_time=ts(T0), end_time=ts(T0 + timedelta(minutes=20))
        )
    )
    m2 = await s4.ws.list_schedule_matching_times(
        ListScheduleMatchingTimesRequest(
            namespace=NS, schedule_id=s4.id, start_time=ts(T0), end_time=ts(T0 + timedelta(minutes=20))
        )
    )
    base = int(T0.timestamp())
    offs = [(t.seconds - base) % 60 + t.nanos / 1e9 for t in m1.start_time]
    out["jitter"] = {
        "count": len(m1.start_time),
        "within 30s": all(o < 30 for o in offs),
        "stable": list(m1.start_time) == list(m2.start_time),
        "whole ms": all(t.nanos % 1_000_000 == 0 for t in m1.start_time),
    }
    # Jitter larger than the interval is capped by the next time.
    s5 = Sched(c, "bigjitter")
    big = ScheduleSpec(interval=[IntervalSpec(interval=secs(10))], jitter=secs(3600))
    out["big jitter create"] = await s5.create(s5.schedule(big, paused=True))
    m = await s5.ws.list_schedule_matching_times(
        ListScheduleMatchingTimesRequest(
            namespace=NS, schedule_id=s5.id, start_time=ts(T0), end_time=ts(T0 + timedelta(minutes=2))
        )
    )
    out["big jitter"] = all(((t.seconds - base) % 10) < 10 for t in m.start_time) and 10 <= len(m.start_time) <= 13
    return out


async def matching(s: Sched, start: datetime | None, end: datetime | None, sid: str | None = None):
    req = ListScheduleMatchingTimesRequest(namespace=NS, schedule_id=sid or s.id)
    if start:
        req.start_time.CopyFrom(ts(start))
    if end:
        req.end_time.CopyFrom(ts(end))
    try:
        r = await s.ws.list_schedule_matching_times(req)
    except RPCError as e:
        return s.err(e)
    return [iso(t) for t in r.start_time]


async def s_matching_errors(c):
    s = Sched(c, "matcherr")
    out = {"create": await s.create(s.schedule(ScheduleSpec(cron_string=["*/30 * * * *"]), paused=True))}
    out["no end"] = await matching(s, T0, None)
    out["no start"] = await matching(s, None, T0)
    out["end before start"] = await matching(s, T0 + timedelta(hours=1), T0)
    out["unknown"] = await matching(s, T0, T0, sid="nobody")
    req = ListScheduleMatchingTimesRequest(
        namespace=NS, schedule_id=s.id, start_time=Timestamp(seconds=10**12), end_time=ts(T0)
    )
    try:
        await s.ws.list_schedule_matching_times(req)
        out["bad timestamp"] = "OK"
    except RPCError as e:
        out["bad timestamp"] = s.err(e)
    # An empty spec never matches.
    s2 = Sched(c, "nospec")
    out["empty spec create"] = await s2.create(Schedule(spec=ScheduleSpec(), action=s2.action()))
    out["empty spec matching"] = await matching(s2, T0, T0 + timedelta(days=1))
    d = await s2.describe()
    out["empty spec info"] = {"future": len(d.info.future_action_times), "spec": spec_dict(d.schedule.spec)}
    return out


async def s_trigger(c):
    s = Sched(c, "trigger")
    out = {"create": await s.create(s.schedule(paused=True, memo=memo(m=1)))}
    at = T0 + timedelta(hours=1, seconds=0.5)
    out["trigger"] = await s.trigger(at)
    d = await s.wait(lambda d: d.info.action_count >= 1)
    out["info"] = s.info(d)
    a = d.info.recent_actions[0]
    out["schedule time"] = iso(a.schedule_time)
    out["actual time set"] = a.HasField("actual_time")
    out["workflow"] = await s.wf(s.wid + "-2024-01-01T01:00:00Z")
    # Same nominal time again: the id is taken by a running workflow, so the start fails.
    out["trigger same time"] = await s.trigger(at, OP.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL)
    await asyncio.sleep(2)
    out["info after same time"] = s.info(await s.describe())
    # Triggered while paused, with the schedule's policy (skip): the first one is still running.
    out["trigger skip"] = await s.trigger(T0 + timedelta(hours=2))
    await asyncio.sleep(2)
    out["info after skip"] = s.info(await s.describe())
    out["trigger allow all"] = await s.trigger(T0 + timedelta(hours=3), OP.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL)
    d = await s.wait(lambda d: d.info.action_count >= 2)
    out["info after allow all"] = s.info(d)
    out["bad policy"] = await s.trigger(T0, 77)
    out["bad time"] = await s.patch(
        trigger_immediately=TriggerImmediatelyRequest(scheduled_time=Timestamp(seconds=10**12))
    )
    out["no patch"] = await no_patch(s)
    out["long notes"] = await s.patch(pause="n" * 1001)
    out["long request id"] = await long_request_patch(s)
    out["unknown"] = await s.patch(sid="nobody", pause="x")
    # Initial patch: triggered as part of creation.
    s2 = Sched(c, "initial")
    out["initial create"] = await s2.create(
        s2.schedule(paused=True),
        initial_patch=SchedulePatch(trigger_immediately=TriggerImmediatelyRequest(scheduled_time=ts(T0))),
    )
    d = await s2.wait(lambda d: d.info.action_count >= 1)
    out["initial info"] = s2.info(d)
    return out


async def no_patch(s: Sched) -> dict:
    try:
        await s.ws.patch_schedule(PatchScheduleRequest(namespace=NS, schedule_id=s.id, request_id="x"))
        return {"code": "OK"}
    except RPCError as e:
        return s.err(e)


async def long_request_patch(s: Sched) -> dict:
    try:
        await s.ws.patch_schedule(
            PatchScheduleRequest(namespace=NS, schedule_id=s.id, patch=SchedulePatch(pause="p"), request_id="r" * 256)
        )
        return {"code": "OK"}
    except RPCError as e:
        return s.err(e)


async def overlap(c, name: str, policy: int, n: int = 3) -> tuple[Sched, dict]:
    """A paused schedule with `policy`, backfilled with n starts one minute apart."""
    s = Sched(c, name)
    out = {
        "create": await s.create(
            s.schedule(
                ScheduleSpec(cron_string=["* * * * *"]), paused=True, policies=SchedulePolicies(overlap_policy=policy)
            )
        )
    }
    out["backfill"] = await s.backfill(T0, T0 + timedelta(minutes=n - 1))
    await s.wait(lambda d: d.info.action_count >= 1 and not d.schedule.state.notes)
    await asyncio.sleep(2)
    out["info"] = s.info(await s.describe())
    return s, out


async def s_overlap_skip(c):
    s, out = await overlap(c, "skip", OP.SCHEDULE_OVERLAP_POLICY_SKIP)
    out["first"] = (await s.wf(s.wid + "-2024-01-01T00:00:00Z"))["status"]
    out["second"] = (await s.wf(s.wid + "-2024-01-01T00:01:00Z")).get("code")
    return out


async def s_overlap_buffer_one(c):
    s, out = await overlap(c, "bufone", OP.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE)
    out["terminate first"] = await s.terminate(s.wid + "-2024-01-01T00:00:00Z")
    await s.wait(lambda d: d.info.action_count >= 2)
    await asyncio.sleep(1)
    out["after first closed"] = s.info(await s.describe())
    out["second"] = (await s.wf(s.wid + "-2024-01-01T00:01:00Z"))["status"]
    return out


async def s_overlap_buffer_all(c):
    s, out = await overlap(c, "bufall", OP.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL)
    for i, wid in enumerate(["00:00", "00:01"]):
        out[f"terminate {i}"] = await s.terminate(f"{s.wid}-2024-01-01T{wid}:00Z")
        d = await s.wait(lambda d, i=i: d.info.action_count >= i + 2)
        out[f"after {i}"] = s.info(d)
    await asyncio.sleep(1)
    out["final"] = s.info(await s.describe())
    return out


async def s_overlap_allow_all(c):
    s, out = await overlap(c, "allowall", OP.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL)
    d = await s.wait(lambda d: d.info.action_count >= 3)
    out["final"] = s.info(d)
    out["third"] = await s.wf(s.wid + "-2024-01-01T00:02:00Z")
    return out


async def s_overlap_cancel_other(c):
    s, out = await overlap(c, "cancel", OP.SCHEDULE_OVERLAP_POLICY_CANCEL_OTHER, n=2)
    first = await s.wf(s.wid + "-2024-01-01T00:00:00Z")
    out["first events"] = first["events"]
    out["terminate first"] = await s.terminate(s.wid + "-2024-01-01T00:00:00Z")
    await s.wait(lambda d: d.info.action_count >= 2)
    await asyncio.sleep(1)
    out["after"] = s.info(await s.describe())
    return out


async def s_overlap_terminate_other(c):
    s, out = await overlap(c, "termother", OP.SCHEDULE_OVERLAP_POLICY_TERMINATE_OTHER, n=2)
    await s.wait(lambda d: d.info.action_count >= 2)
    await asyncio.sleep(1)
    out["after"] = s.info(await s.describe())
    first = await s.wf(s.wid + "-2024-01-01T00:00:00Z")
    out["first"] = {"status": first["status"], "events": first["events"]}
    h = await s.ws.get_workflow_execution_history(
        GetWorkflowExecutionHistoryRequest(
            namespace=NS, execution=WorkflowExecution(workflow_id=s.wid + "-2024-01-01T00:00:00Z")
        )
    )
    t = h.history.events[-1].workflow_execution_terminated_event_attributes
    out["terminated"] = {"reason": t.reason, "identity": s.norm(t.identity)}
    return out


async def s_interval(c):
    s = Sched(c, "interval")
    spec = ScheduleSpec(interval=[IntervalSpec(interval=secs(2))])
    out = {"create": await s.create(s.schedule(spec))}
    d = await s.wait(lambda d: d.info.overlap_skipped >= 2, timeout=15)
    i = d.info
    out["first started"] = i.action_count == 1
    out["later ones skipped"] = i.overlap_skipped >= 2
    out["schedule times on the interval"] = all(
        a.schedule_time.seconds % 2 == 0 and a.schedule_time.nanos == 0 for a in i.recent_actions
    )
    out["workflow id suffix"] = bool(
        re.fullmatch(
            r"<wid>-\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", s.short(i.recent_actions[0].start_workflow_result.workflow_id)
        )
    )
    out["future spacing"] = set(deltas(i.future_action_times)) == {2}
    out["future count"] = len(i.future_action_times)
    out["running"] = len(i.running_workflows)
    out["pause"] = await s.patch(pause="stop for now")
    d = await s.describe()
    before = d.info.overlap_skipped
    out["paused info"] = {k: v for k, v in s.untimed(d).items() if k not in ("skipped",)}
    out["future while paused"] = len(d.info.future_action_times)
    await asyncio.sleep(3)
    d = await s.describe()
    out["nothing while paused"] = d.info.overlap_skipped == before and d.info.action_count == 1
    out["unpause"] = await s.patch(unpause="go again")
    d = await s.describe()
    out["unpaused"] = {
        "paused": d.schedule.state.paused,
        "notes": d.schedule.state.notes,
        "token": d.conflict_token.hex(),
    }
    out["pause and unpause together"] = await s.patch(pause="a", unpause="b")
    d = await s.describe()
    out["after both"] = {
        "paused": d.schedule.state.paused,
        "notes": d.schedule.state.notes,
        "token": d.conflict_token.hex(),
    }
    out["terminate running"] = await s.terminate(i.running_workflows[0].workflow_id) if i.running_workflows else "none"
    d = await s.wait(lambda d: d.info.action_count >= 2, timeout=10)
    out["next one starts"] = d.info.action_count >= 2
    out["first recorded terminated"] = d.info.recent_actions[0].start_workflow_status
    return out


async def s_remaining_actions(c):
    s = Sched(c, "remaining")
    spec = ScheduleSpec(interval=[IntervalSpec(interval=secs(1))])
    state = ScheduleState(limited_actions=True, remaining_actions=2)
    out = {
        "create": await s.create(
            s.schedule(
                spec, state=state, policies=SchedulePolicies(overlap_policy=OP.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL)
            )
        )
    }
    d = await s.wait(lambda d: d.info.action_count >= 2, timeout=15)
    await asyncio.sleep(2)
    d = await s.describe()
    out["info"] = s.untimed(d)
    out["state"] = spec_dict(d.schedule.state)
    out["future"] = len(d.info.future_action_times)
    # A trigger still runs with no actions left.
    out["trigger"] = await s.trigger(T0)
    d = await s.wait(lambda d: d.info.action_count >= 3)
    out["after trigger"] = {
        "actions": d.info.action_count,
        "state": spec_dict(d.schedule.state),
        "token": d.conflict_token.hex(),
    }
    # Future times are capped by the remaining actions.
    s2 = Sched(c, "remaining2")
    out["capped create"] = await s2.create(
        s2.schedule(state=ScheduleState(limited_actions=True, remaining_actions=3, paused=True))
    )
    d = await s2.describe()
    out["capped future"] = len(d.info.future_action_times)
    return out


async def s_update(c):
    s = Sched(c, "update")
    out = {"create": await s.create(s.schedule(paused=True))}
    d = await s.describe()
    tok = d.conflict_token
    new = s.schedule(
        ScheduleSpec(cron_string=["0 */2 * * *"], jitter=secs(5)),
        paused=True,
        policies=SchedulePolicies(
            overlap_policy=OP.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL, catchup_window=secs(5), pause_on_failure=True
        ),
    )
    new.state.notes = "updated"
    out["stale token"] = await s.update(new, token=bytes.fromhex("0000000000000063"))
    await asyncio.sleep(1)
    d = await s.describe()
    out["after stale token"] = {
        "spec": spec_dict(d.schedule.spec),
        "token": d.conflict_token.hex(),
        "update time": d.info.HasField("update_time"),
    }
    out["update"] = await s.update(new, token=tok)
    d = await s.wait(lambda d: d.schedule.state.notes == "updated")
    out["after update"] = {
        "spec": spec_dict(d.schedule.spec),
        "policies": spec_dict(d.schedule.policies),
        "state": spec_dict(d.schedule.state),
        "token": d.conflict_token.hex(),
        "update time": d.info.HasField("update_time"),
        "future spacing": set(deltas(d.info.future_action_times)) <= {7200},
    }
    out["update no token"] = await s.update(s.schedule(paused=True))
    d = await s.wait(lambda d: d.schedule.state.notes == "")
    out["after no token"] = {"token": d.conflict_token.hex(), "policies": spec_dict(d.schedule.policies)}
    out["memo"] = await s.update(s.schedule(paused=True), memo=memo(a=1))
    out["no action"] = await s.update(Schedule(spec=ScheduleSpec()))
    out["bad spec"] = await s.update(s.schedule(ScheduleSpec(cron_string=["bad"])))
    out["bad policy"] = await s.update(s.schedule(policies=SchedulePolicies(overlap_policy=50)))
    out["no type"] = await s.update(
        Schedule(action=ScheduleAction(start_workflow=NewWorkflowExecutionInfo(workflow_id="x")))
    )
    out["long request id"] = await long_request_update(s)
    out["unknown"] = await s.update(s.schedule(), sid="nobody")
    return out


async def long_request_update(s: Sched) -> dict:
    try:
        await s.ws.update_schedule(
            UpdateScheduleRequest(namespace=NS, schedule_id=s.id, schedule=s.schedule(), request_id="r" * 256)
        )
        return {"code": "OK"}
    except RPCError as e:
        return s.err(e)


async def s_delete(c):
    s = Sched(c, "delete")
    out = {"create": await s.create(s.schedule(paused=True))}
    out["trigger"] = await s.trigger(T0)
    d = await s.wait(lambda d: d.info.action_count >= 1)
    out["delete"] = await s.delete()
    out["describe"] = await s.describe_code()
    out["delete again"] = await s.delete()
    out["patch"] = await s.patch(pause="x")
    out["update"] = await s.update(s.schedule())
    out["matching"] = await matching(s, T0, T0 + timedelta(hours=2))
    out["started workflow keeps running"] = (await s.wf(s.wid + "-2024-01-01T00:00:00Z"))["status"]
    out["recreate"] = await s.create(s.schedule(paused=True))
    d = await s.describe()
    out["recreated info"] = s.info(d)
    out["delete unknown"] = await Sched(c, "nobody").delete()
    return out


async def s_list(c):
    tag = uuid.uuid4().hex[:6]
    ss = [Sched(c, f"list{tag}{i}") for i in range(3)]
    out = {}
    for i, s in enumerate(ss):
        out[f"create {i}"] = await s.create(s.schedule(paused=i == 1), memo=memo(n=i))
        await asyncio.sleep(0.05)
    out["pause 1 notes"] = await ss[1].patch(pause="held")
    ids = {s.id: f"s{i}" for i, s in enumerate(ss)}

    async def lst(query: str = "", size: int = 0, token: bytes = b""):
        await asyncio.sleep(0.5)  # stay under the Go server's visibility rate limit
        return await c.workflow_service.list_schedules(
            ListSchedulesRequest(namespace=NS, maximum_page_size=size, query=query, next_page_token=token)
        )

    async def ours(query: str = "", size: int = 0) -> list:
        r = await lst(query, size)
        return [e for e in r.schedules if e.schedule_id in ids]

    # Visibility is eventually consistent on the Go server.
    for _ in range(100):
        es = await ours()
        if len(es) == 3 and any(e.info.notes == "held" for e in es):
            break
        await asyncio.sleep(0.5)
    out["listed"] = [ids[e.schedule_id] for e in es]
    out["entries"] = [
        {
            "id": ids[e.schedule_id],
            "memo": sorted(e.memo.fields),
            "sa": sorted(e.search_attributes.indexed_fields),
            "paused": e.info.paused,
            "notes": e.info.notes,
            "type": e.info.workflow_type.name,
            "spec": spec_dict(e.info.spec),
            "future": len(e.info.future_action_times),
            "recent": len(e.info.recent_actions),
        }
        for e in es
    ]
    out["by id"] = [ids[e.schedule_id] for e in await ours(f"ScheduleId = '{ss[2].id}'")]
    out["by id not"] = sorted(ids[e.schedule_id] for e in await ours(f"ScheduleId != '{ss[2].id}'"))
    out["paused"] = sorted(ids[e.schedule_id] for e in await ours("TemporalSchedulePaused = true"))
    out["not paused"] = sorted(ids[e.schedule_id] for e in await ours("TemporalSchedulePaused = false"))
    out["paused and id"] = sorted(
        ids[e.schedule_id] for e in await ours(f"TemporalSchedulePaused = false AND ScheduleId = '{ss[0].id}'")
    )
    for name, q in {
        "by workflow type": "WorkflowType = 'Scheduled'",
        "by status": "ExecutionStatus = 'Running'",
        "by division": "TemporalNamespaceDivision = 'x'",
        "by start time": "TemporalScheduledStartTime = '2024-01-01T00:00:00Z'",
        "unknown field": "NoSuchField = 'x'",
        "dangling or": "ScheduleId = 'x' OR",
    }.items():
        try:
            await lst(q)
            out[name] = "OK"
        except RPCError as e:
            out[name] = {"code": e.status.name, "message": e.message}
    # Paging through just these three (ids are unique to this run).
    q = f"ScheduleId = '{ss[0].id}' OR ScheduleId = '{ss[1].id}' OR ScheduleId = '{ss[2].id}'"
    try:
        p1 = await lst(q, size=2)
        p2 = await lst(q, size=2, token=p1.next_page_token)
        out["page sizes"] = [len(p1.schedules), len(p2.schedules), bool(p1.next_page_token), bool(p2.next_page_token)]
    except RPCError as e:
        out["page sizes"] = {"code": e.status.name}
    try:
        await asyncio.sleep(0.5)
        cnt = await c.workflow_service.count_schedules(
            CountSchedulesRequest(namespace=NS, query=f"ScheduleId = '{ss[0].id}'")
        )
        out["count by id"] = cnt.count
    except RPCError as e:
        out["count by id"] = {"code": e.status.name, "message": e.message}
    out["delete 0"] = await ss[0].delete()
    for _ in range(100):
        if len(await ours()) == 2:
            break
        await asyncio.sleep(0.5)
    out["after delete"] = sorted(ids[e.schedule_id] for e in await ours())
    return out


async def s_backfill(c):
    s = Sched(c, "backfill")
    spec = ScheduleSpec(cron_string=["* * * * *"])
    out = {
        "create": await s.create(
            s.schedule(
                spec, paused=True, policies=SchedulePolicies(overlap_policy=OP.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL)
            )
        )
    }
    out["backfill"] = await s.backfill(T0, T0 + timedelta(minutes=4, seconds=30))
    d = await s.wait(lambda d: d.info.action_count >= 5)
    await asyncio.sleep(1)
    d = await s.describe()
    out["info"] = s.info(d)
    out["schedule times"] = [iso(a.schedule_time) for a in d.info.recent_actions]
    # Longer than ten actions: done ten per pass, a second apart.
    out["long backfill"] = await s.backfill(T0 + timedelta(hours=1), T0 + timedelta(hours=1, minutes=14))
    d = await s.wait(lambda d: d.info.action_count >= 20, timeout=20)
    await asyncio.sleep(1)
    d = await s.describe()
    out["after long"] = {
        "actions": d.info.action_count,
        "recent": [s.short(a.start_workflow_result.workflow_id) for a in d.info.recent_actions],
    }
    # Backfill of a range that matches nothing, and with the start after the end.
    out["empty range"] = await s.backfill(T0 + timedelta(seconds=1), T0 + timedelta(seconds=30))
    out["reversed"] = await s.backfill(T0 + timedelta(hours=5), T0 + timedelta(hours=4))
    await asyncio.sleep(1)
    out["after empty"] = (await s.describe()).info.action_count
    out["bad policy"] = await s.backfill(T0, T0, 33)
    # Skip policy: the first backfilled start runs, the rest overlap.
    s2 = Sched(c, "backfillskip")
    out["skip create"] = await s2.create(s2.schedule(spec, paused=True))
    out["skip backfill"] = await s2.backfill(T0, T0 + timedelta(minutes=3))
    await s2.wait(lambda d: d.info.action_count >= 1)
    await asyncio.sleep(1)
    out["skip info"] = s2.info(await s2.describe())
    return out


async def s_results(c):
    """Pause on failure and the last completion result, which the scheduler learns by watching."""
    s = Sched(c, "results")
    pol = SchedulePolicies(overlap_policy=OP.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE, pause_on_failure=True)
    out = {"create": await s.create(s.schedule(ScheduleSpec(cron_string=["* * * * *"]), paused=True, policies=pol))}
    # Two starts: the second waits (buffer one) until the first closes, so the scheduler watches it.
    out["backfill"] = await s.backfill(T0, T0 + timedelta(minutes=1))
    d = await s.wait(lambda d: d.info.action_count >= 1)
    out["complete first"] = await s.close_next([complete_cmd()])
    d = await s.wait(lambda d: d.info.action_count >= 2)
    out["after first"] = s.info(d)
    second = await s.wf(s.wid + "-2024-01-01T00:01:00Z")
    out["second got last result"] = second["last_completion_result"]
    # Fail the second while a third waits: the schedule pauses.
    out["backfill third"] = await s.backfill(T0 + timedelta(minutes=2), T0 + timedelta(minutes=2))
    await asyncio.sleep(1)
    fail = Command(
        command_type=CommandType.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION,
        fail_workflow_execution_command_attributes=FailWorkflowExecutionCommandAttributes(
            failure=Failure(message="boom")
        ),
    )
    out["fail second"] = await s.close_next([fail])
    d = await s.wait(lambda d: d.info.action_count >= 3)
    await asyncio.sleep(1)
    d = await s.describe()
    out["after failure"] = s.info(d)
    third = await s.wf(s.wid + "-2024-01-01T00:02:00Z")
    out["third"] = {"last result": third["last_completion_result"], "continued failure": third["continued_failure"]}
    # Without a waiting start nothing watches: describe notices the closed run and refreshes.
    out["terminate third"] = await s.terminate(s.wid + "-2024-01-01T00:02:00Z")
    await asyncio.sleep(1)
    d = await s.describe()
    out["describe filters closed"] = [s.short(r.workflow_id) for r in d.info.running_workflows]
    d = await s.wait(lambda d: d.info.recent_actions[-1].start_workflow_status != 1)
    out["refreshed"] = s.info(d)
    return out


SCENARIOS = [
    s_create_describe,
    s_create_errors,
    s_spec_canonical,
    s_matching_errors,
    s_trigger,
    s_overlap_skip,
    s_overlap_buffer_one,
    s_overlap_buffer_all,
    s_overlap_allow_all,
    s_overlap_cancel_other,
    s_overlap_terminate_other,
    s_interval,
    s_remaining_actions,
    s_update,
    s_delete,
    s_list,
    s_backfill,
    s_results,
]


async def main(addr: str) -> None:
    global NS
    c = await Client.connect(addr)
    NS = wp.NS = await ready_namespace(c)
    out = {}
    results = await asyncio.gather(*[s(c) for s in SCENARIOS], return_exceptions=True)
    for s, res in zip(SCENARIOS, results):
        name = s.__name__[2:]
        if isinstance(res, BaseException):
            out[name] = {"error": f"{type(res).__name__}: {res}"}
        else:
            for k, v in res.items():
                out[f"{name} / {k}"] = v
    print(json.dumps(out, indent=1, default=str))


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
