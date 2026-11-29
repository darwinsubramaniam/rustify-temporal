"""Worker deployments parity check (worker versioning, the current generation): create, describe,
list and delete deployments and versions, versions registered by polls with deployment options,
current and ramping versions (routing config, revision numbers, conflict tokens), the manager
identity, version metadata, compute config (worker controller off), drainage, task queue
versioning info and the Go server's limits, driven with raw API calls and printed as JSON so the
Go Temporal server and rustify-temporal can be compared.

Usage: python e2e/deployment_parity.py HOST:PORT
"""

import asyncio
import json
import os
import re
import sys
import time
from datetime import timedelta
from pathlib import Path

from google.protobuf.json_format import MessageToDict
from temporalio.api.common.v1 import Payload
from temporalio.api.compute.v1 import ComputeConfig, ComputeConfigScalingGroup, ComputeConfigScalingGroupUpdate
from temporalio.api.deployment.v1 import WorkerDeploymentOptions, WorkerDeploymentVersion
from temporalio.api.enums.v1 import TaskQueueKind, TaskQueueType, WorkerVersioningMode
from temporalio.api.taskqueue.v1 import TaskQueue
from temporalio.api.workflowservice.v1 import (
    CreateWorkerDeploymentRequest,
    CreateWorkerDeploymentVersionRequest,
    DeleteWorkerDeploymentRequest,
    DeleteWorkerDeploymentVersionRequest,
    DescribeTaskQueueRequest,
    DescribeWorkerDeploymentRequest,
    DescribeWorkerDeploymentVersionRequest,
    ListWorkerDeploymentsRequest,
    PollActivityTaskQueueRequest,
    PollWorkflowTaskQueueRequest,
    SetWorkerDeploymentCurrentVersionRequest,
    SetWorkerDeploymentManagerRequest,
    SetWorkerDeploymentRampingVersionRequest,
    UpdateWorkerDeploymentVersionComputeConfigRequest,
    UpdateWorkerDeploymentVersionMetadataRequest,
    ValidateWorkerDeploymentVersionComputeConfigRequest,
)
from temporalio.client import Client
from temporalio.service import RPCError

sys.path.insert(0, str(Path(__file__).parent))
import wft_parity as wp
from wft_parity import ready_namespace

VERSIONED = WorkerVersioningMode.WORKER_VERSIONING_MODE_VERSIONED
WF, ACT = 1, 2
V = WorkerDeploymentVersion
# Namespaces whose names show up in messages, replaced by a label.
NAMESPACES: dict[str, str] = {}


def ns() -> str:
    return wp.NS


def norm_msg(m: str) -> str:
    """Go's protobuf errors put a space or a non-breaking space after "proto:", and one or two
    spaces between fields, depending on the build; namespaces are random."""
    m = re.sub(r" {2,}", " ", m.replace("proto:\u00a0", "proto: "))
    m = re.sub(r"retry \([0-9a-f]+\)", "retry (<hash>)", m)
    for real, label in NAMESPACES.items():
        m = m.replace(real, label)
    return m


UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
TIME_KEYS = re.compile(r"(Time|time)$")
# Go's routing config propagation is asynchronous and its "in progress" state sometimes never
# clears (a Go race); rustify propagates in the same change, so the state isn't compared.
DROP = {"routingConfigUpdateState"}


def canon(v, key: str = ""):
    """Sorted keys; times reduced to whether they're set (the Go zero time and the Unix epoch
    kept), tokens to their shape, generated identities to a label, task queues sorted (Go
    reports them in map order)."""
    if isinstance(v, dict):
        return {k: canon(v[k], k) for k in sorted(v) if k not in DROP}
    if isinstance(v, list):
        items = [canon(x) for x in v]
        if key in ("taskQueueInfos", "versionTaskQueues"):
            items.sort(key=lambda x: (x.get("name", ""), x.get("type", "")))
        return items
    if isinstance(v, str) and TIME_KEYS.search(key):
        return v if v.startswith(("0001-01-01", "1970-01-01")) else "<time>"
    if key == "conflictToken":
        return "<token>"
    if isinstance(v, str) and UUID.match(v):
        return "<uuid>"
    if isinstance(v, str):
        return norm_msg(v)
    return v


async def call(coro, shape=None):
    try:
        r = await coro
    except RPCError as e:
        return {"code": e.status.name, "message": norm_msg(e.message)}
    d = MessageToDict(r)
    return canon(shape(d) if shape else d)


async def raw(coro):
    """The response itself (or the error, as call() shows it)."""
    try:
        return await coro
    except RPCError as e:
        return {"code": e.status.name, "message": norm_msg(e.message)}


def opts(name: str, build: str, mode=VERSIONED) -> WorkerDeploymentOptions:
    return WorkerDeploymentOptions(deployment_name=name, build_id=build, worker_versioning_mode=mode)


async def poll(c, tq: str, o=None, kind=WF, identity: str = "worker", timeout: float = 3, tq_msg=None, namespace=None):
    """One poll; returns its outcome (an empty response once it times out)."""
    tqm = tq_msg or TaskQueue(name=tq)
    n = namespace or ns()
    if kind == WF:
        req = PollWorkflowTaskQueueRequest(namespace=n, task_queue=tqm, identity=identity, deployment_options=o)
        f = c.workflow_service.poll_workflow_task_queue
    else:
        req = PollActivityTaskQueueRequest(namespace=n, task_queue=tqm, identity=identity, deployment_options=o)
        f = c.workflow_service.poll_activity_task_queue
    return await call(f(req, timeout=timedelta(seconds=timeout)))


class D:
    """Calls on one deployment."""

    def __init__(self, c, name: str, namespace: str | None = None):
        self._c = c
        self.ws = c.workflow_service
        self.name = name
        self.ns = namespace or ns()
        # The routing this script has set, to recognize a Go answer described in fix_previous().
        self.cur = "__unversioned__"
        self.ramp = ("", 0.0)

    def version_string(self, v: str):
        if v in ("", "__unversioned__"):
            return None
        d, b = v.split(".", 1)
        return {"buildId": b, "deploymentName": d}

    def fix_previous(self, r: dict, requested: str, pct: float | None = None) -> dict:
        """Under load the Go server sometimes applies a routing change, loses the answer to the
        workflow continuing as new, retries the update on the new run and answers that retry as
        a no-change (previous = requested). Such an answer is shown as the change's own answer;
        the describes that follow check the state itself."""
        if "code" in r:
            return r
        prev = r.get("previousVersion", "")
        if pct is None:
            if prev == requested and requested != self.cur:
                r = {k: v for k, v in r.items() if not k.startswith("previous")}
                if self.cur:
                    r["previousVersion"] = self.cur
                if self.version_string(self.cur):
                    r["previousDeploymentVersion"] = self.version_string(self.cur)
            if requested == self.ramp[0]:
                self.ramp = ("", 0.0)
            self.cur = requested
        else:
            same = prev == requested and r.get("previousPercentage", 0) == pct
            if same and (requested, pct) != self.ramp:
                r = {k: v for k, v in r.items() if not k.startswith("previous")}
                if self.ramp[0]:
                    r["previousVersion"] = self.ramp[0]
                if self.ramp[1]:
                    r["previousPercentage"] = self.ramp[1]
                if self.version_string(self.ramp[0]):
                    r["previousDeploymentVersion"] = self.version_string(self.ramp[0])
            self.ramp = (requested, pct)
        return dict(sorted(r.items()))

    def v(self, build: str) -> WorkerDeploymentVersion:
        return V(deployment_name=self.name, build_id=build)

    async def create(self, **kw):
        return await call(
            self.ws.create_worker_deployment(
                CreateWorkerDeploymentRequest(namespace=self.ns, deployment_name=self.name, **kw)
            )
        )

    async def create_raw(self, **kw):
        return await raw(
            self.ws.create_worker_deployment(
                CreateWorkerDeploymentRequest(namespace=self.ns, deployment_name=self.name, **kw)
            )
        )

    async def create_version(self, build: str, **kw):
        return await call(
            self.ws.create_worker_deployment_version(
                CreateWorkerDeploymentVersionRequest(namespace=self.ns, deployment_version=self.v(build), **kw)
            )
        )

    async def describe(self):
        return await call(
            self.ws.describe_worker_deployment(
                DescribeWorkerDeploymentRequest(namespace=self.ns, deployment_name=self.name)
            )
        )

    async def describe_raw(self):
        return await raw(
            self.ws.describe_worker_deployment(
                DescribeWorkerDeploymentRequest(namespace=self.ns, deployment_name=self.name)
            )
        )

    async def describe_version(self, build: str, stats: bool = False):
        return await call(
            self.ws.describe_worker_deployment_version(
                DescribeWorkerDeploymentVersionRequest(
                    namespace=self.ns, deployment_version=self.v(build), report_task_queue_stats=stats
                )
            )
        )

    async def propagated(self, synced: list[str]):
        """Wait until a routing change has reached the task queues it syncs to. The Go server
        answers SetCurrent/SetRamping before the routing config is propagated to every task
        queue and type of the versions involved (an asynchronous user-data sync); rustify
        applies it at once. Either way the describes that follow see the settled state. On a
        timeout the steps record whatever the queues show, so a real difference still shows."""
        d = await self.describe()
        rc = d.get("workerDeploymentInfo", {}).get("routingConfig", {})
        want = (
            rc.get("currentVersion", ""),
            rc.get("rampingVersion", ""),
            rc.get("rampingVersionPercentage", 0),
        )
        builds = {v[len(self.name) + 1 :] for v in synced if v.startswith(self.name + ".")}
        queues = set()
        for b in builds:
            info = (await self.describe_version(b)).get("workerDeploymentVersionInfo", {})
            for q in info.get("taskQueueInfos", []):
                queues.add((q["name"], q["type"]))
        deadline = time.monotonic() + 30
        for name, kind in sorted(queues):
            while True:
                vi = await dtq(self._c, name, TaskQueueType.Value(kind), namespace=self.ns) or {}
                got = (
                    (
                        vi.get("currentVersion", ""),
                        vi.get("rampingVersion", ""),
                        vi.get("rampingVersionPercentage", 0),
                    )
                    if isinstance(vi, dict)
                    else None
                )
                if got == want or time.monotonic() > deadline:
                    if got != want:
                        print(f"routing of {self.name} not on {name}/{kind}: {got} != {want}", file=sys.stderr)
                    break
                await asyncio.sleep(0.2)

    def synced_by(self, cur: str, ramp: str, requested: str, setting_current: bool) -> list[str]:
        """The versions whose task queues a routing change syncs to, as the Go deployment
        workflow picks them: the new and the previous current version; the new and the previous
        ramping version, or the current version when the ramp is unversioned."""
        if setting_current:
            return [requested, cur]
        if not requested:
            return [ramp] if ramp not in ("", "__unversioned__") else [cur]
        out = [requested] if requested != "__unversioned__" else [cur]
        return out + ([ramp] if ramp not in ("", "__unversioned__", requested) else [])

    async def set_current(self, build: str = "", **kw):
        cur, ramp = self.cur, self.ramp[0]
        r = await call(
            self.ws.set_worker_deployment_current_version(
                SetWorkerDeploymentCurrentVersionRequest(
                    namespace=self.ns, deployment_name=self.name, build_id=build, **kw
                )
            )
        )
        requested = f"{self.name}.{build}" if build else "__unversioned__"
        r = self.fix_previous(r, requested)
        if "code" not in r:
            await self.propagated(self.synced_by(cur, ramp, requested, True))
        return r

    async def set_current_raw(self, build: str = "", **kw):
        return await raw(
            self.ws.set_worker_deployment_current_version(
                SetWorkerDeploymentCurrentVersionRequest(
                    namespace=self.ns, deployment_name=self.name, build_id=build, **kw
                )
            )
        )

    async def set_ramping(self, build: str = "", pct: float = 0, **kw):
        cur, ramp = self.cur, self.ramp[0]
        r = await call(
            self.ws.set_worker_deployment_ramping_version(
                SetWorkerDeploymentRampingVersionRequest(
                    namespace=self.ns, deployment_name=self.name, build_id=build, percentage=pct, **kw
                )
            )
        )
        requested = f"{self.name}.{build}" if build else ("__unversioned__" if pct > 0 else "")
        r = self.fix_previous(r, requested, float(pct))
        if "code" not in r:
            await self.propagated(self.synced_by(cur, ramp, requested, False))
        return r

    async def set_manager(self, identity: str, manager: str | None = None, self_: bool = False, **kw):
        req = SetWorkerDeploymentManagerRequest(namespace=self.ns, deployment_name=self.name, identity=identity, **kw)
        if self_:
            req.self = True
        elif manager is not None:
            req.manager_identity = manager
        return await call(self.ws.set_worker_deployment_manager(req))

    async def delete_version(self, build: str, **kw):
        return await call(
            self.ws.delete_worker_deployment_version(
                DeleteWorkerDeploymentVersionRequest(namespace=self.ns, deployment_version=self.v(build), **kw)
            )
        )

    async def delete(self, **kw):
        return await call(
            self.ws.delete_worker_deployment(
                DeleteWorkerDeploymentRequest(namespace=self.ns, deployment_name=self.name, **kw)
            )
        )

    async def metadata(self, build: str, upsert=None, remove=None, **kw):
        return await call(
            self.ws.update_worker_deployment_version_metadata(
                UpdateWorkerDeploymentVersionMetadataRequest(
                    namespace=self.ns,
                    deployment_version=self.v(build),
                    upsert_entries=upsert or {},
                    remove_entries=remove or [],
                    **kw,
                )
            )
        )

    async def settled(self, want=None, tries: int = 60):
        """Describe once the Go server's deployment has caught up: its version summaries sync
        back from the version workflows asynchronously."""
        d = None
        for _ in range(tries):
            d = await self.describe()
            if want is None or want(d):
                return d
            await asyncio.sleep(0.5)
        return d


def summaries(d) -> dict:
    """Version summaries by build id."""
    out = {}
    for s in d.get("workerDeploymentInfo", {}).get("versionSummaries", []):
        out[s["deploymentVersion"]["buildId"]] = s
    return out


def status_of(d, build: str) -> str:
    return summaries(d).get(build, {}).get("status", "")


async def dtq(c, tq: str, kind=WF, namespace=None):
    """DescribeTaskQueue's versioning info."""
    return await call(
        c.workflow_service.describe_task_queue(
            DescribeTaskQueueRequest(namespace=namespace or ns(), task_queue=TaskQueue(name=tq), task_queue_type=kind)
        ),
        lambda d: d.get("versioningInfo"),
    )


def token_of(r) -> bytes:
    return getattr(r, "conflict_token", b"") if not isinstance(r, dict) else b""


# ---------------- scenarios ----------------


async def s_validation(c):
    """Every operation's checks, in Go's order."""
    ws = c.workflow_service
    out = {}
    long = "x" * 109
    ok108 = "y" * 108
    names = {
        "empty": "",
        "dot": "a.b",
        "colon": "a:b",
        "underscores": "__a",
        "too long": long,
        "longest": ok108,
    }
    for label, name in names.items():
        out[f"create deployment, name {label}"] = await call(
            ws.create_worker_deployment(CreateWorkerDeploymentRequest(namespace=ns(), deployment_name=name))
        )
        out[f"describe deployment, name {label}"] = await call(
            ws.describe_worker_deployment(DescribeWorkerDeploymentRequest(namespace=ns(), deployment_name=name))
        )
        out[f"delete deployment, name {label}"] = await call(
            ws.delete_worker_deployment(DeleteWorkerDeploymentRequest(namespace=ns(), deployment_name=name))
        )
        out[f"set current, name {label}"] = await call(
            ws.set_worker_deployment_current_version(
                SetWorkerDeploymentCurrentVersionRequest(namespace=ns(), deployment_name=name, build_id="b")
            )
        )
        out[f"set ramping, name {label}"] = await call(
            ws.set_worker_deployment_ramping_version(
                SetWorkerDeploymentRampingVersionRequest(
                    namespace=ns(), deployment_name=name, build_id="b", percentage=5
                )
            )
        )
        out[f"set manager, name {label}"] = await call(
            ws.set_worker_deployment_manager(
                SetWorkerDeploymentManagerRequest(
                    namespace=ns(), deployment_name=name, identity="me", manager_identity="m"
                )
            )
        )
        out[f"create version, name {label}"] = await call(
            ws.create_worker_deployment_version(
                CreateWorkerDeploymentVersionRequest(
                    namespace=ns(), deployment_version=V(deployment_name=name, build_id="b")
                )
            )
        )
        out[f"create version, build {label}"] = await call(
            ws.create_worker_deployment_version(
                CreateWorkerDeploymentVersionRequest(
                    namespace=ns(), deployment_version=V(deployment_name="vd", build_id=name)
                )
            )
        )
        out[f"describe version, name {label}"] = await call(
            ws.describe_worker_deployment_version(
                DescribeWorkerDeploymentVersionRequest(
                    namespace=ns(), deployment_version=V(deployment_name=name, build_id="b")
                )
            )
        )
        out[f"describe version, build {label}"] = await call(
            ws.describe_worker_deployment_version(
                DescribeWorkerDeploymentVersionRequest(
                    namespace=ns(), deployment_version=V(deployment_name="vd", build_id=name)
                )
            )
        )
        out[f"delete version, name {label}"] = await call(
            ws.delete_worker_deployment_version(
                DeleteWorkerDeploymentVersionRequest(
                    namespace=ns(), deployment_version=V(deployment_name=name, build_id="b")
                )
            )
        )
        out[f"poll, name {label}"] = await poll(c, "val-tq", opts(name, "b"))
        out[f"poll, build {label}"] = await poll(c, "val-tq", opts("vd", name), kind=ACT)
    for label, n in [("empty", ""), ("unknown", "no-such-namespace")]:
        out[f"create deployment, namespace {label}"] = await call(
            ws.create_worker_deployment(CreateWorkerDeploymentRequest(namespace=n, deployment_name="d"))
        )
        out[f"create version, namespace {label}"] = await call(
            ws.create_worker_deployment_version(
                CreateWorkerDeploymentVersionRequest(
                    namespace=n, deployment_version=V(deployment_name="d", build_id="b")
                )
            )
        )
        out[f"describe deployment, namespace {label}"] = await call(
            ws.describe_worker_deployment(DescribeWorkerDeploymentRequest(namespace=n, deployment_name="d"))
        )
        out[f"describe version, namespace {label}"] = await call(
            ws.describe_worker_deployment_version(
                DescribeWorkerDeploymentVersionRequest(
                    namespace=n, deployment_version=V(deployment_name="d", build_id="b")
                )
            )
        )
        out[f"list, namespace {label}"] = await call(
            ws.list_worker_deployments(ListWorkerDeploymentsRequest(namespace=n))
        )
        out[f"delete deployment, namespace {label}"] = await call(
            ws.delete_worker_deployment(DeleteWorkerDeploymentRequest(namespace=n, deployment_name="d"))
        )
        out[f"delete version, namespace {label}"] = await call(
            ws.delete_worker_deployment_version(
                DeleteWorkerDeploymentVersionRequest(
                    namespace=n, deployment_version=V(deployment_name="d", build_id="b")
                )
            )
        )
        out[f"set current, namespace {label}"] = await call(
            ws.set_worker_deployment_current_version(
                SetWorkerDeploymentCurrentVersionRequest(namespace=n, deployment_name="d")
            )
        )
        out[f"set ramping, namespace {label}"] = await call(
            ws.set_worker_deployment_ramping_version(
                SetWorkerDeploymentRampingVersionRequest(namespace=n, deployment_name="d")
            )
        )
        out[f"set manager, namespace {label}"] = await call(
            ws.set_worker_deployment_manager(
                SetWorkerDeploymentManagerRequest(namespace=n, deployment_name="d", identity="me")
            )
        )
        out[f"metadata, namespace {label}"] = await call(
            ws.update_worker_deployment_version_metadata(
                UpdateWorkerDeploymentVersionMetadataRequest(namespace=n, remove_entries=["k"])
            )
        )
        out[f"compute config, namespace {label}"] = await call(
            ws.update_worker_deployment_version_compute_config(
                UpdateWorkerDeploymentVersionComputeConfigRequest(
                    namespace=n, deployment_version=V(deployment_name="d", build_id="b")
                )
            )
        )
        out[f"validate compute config, namespace {label}"] = await call(
            ws.validate_worker_deployment_version_compute_config(
                ValidateWorkerDeploymentVersionComputeConfigRequest(namespace=n)
            )
        )
    # Version strings and the other request fields.
    DV = DescribeWorkerDeploymentVersionRequest
    for label, s in [
        ("no delimiter", "abc"),
        ("empty name", ".b"),
        ("empty build", "a."),
        ("unversioned", "__unversioned__"),
        ("colon form", "vd:b"),
        ("both delimiters", "vd:b.c"),
        ("dot then colon", "vd.b:c"),
    ]:
        out[f"describe version string {label}"] = await call(
            ws.describe_worker_deployment_version(DV(namespace=ns(), version=s))
        )
        out[f"delete version string {label}"] = await call(
            ws.delete_worker_deployment_version(DeleteWorkerDeploymentVersionRequest(namespace=ns(), version=s))
        )
        out[f"set current version string {label}"] = await call(
            ws.set_worker_deployment_current_version(
                SetWorkerDeploymentCurrentVersionRequest(namespace=ns(), deployment_name="vd", version=s)
            )
        )
        out[f"set ramping version string {label}"] = await call(
            ws.set_worker_deployment_ramping_version(
                SetWorkerDeploymentRampingVersionRequest(namespace=ns(), deployment_name="vd", version=s, percentage=1)
            )
        )
    out["describe version, nothing"] = await call(ws.describe_worker_deployment_version(DV(namespace=ns())))
    out["delete version, nothing"] = await call(
        ws.delete_worker_deployment_version(DeleteWorkerDeploymentVersionRequest(namespace=ns()))
    )
    out["delete version, empty version"] = await call(
        ws.delete_worker_deployment_version(
            DeleteWorkerDeploymentVersionRequest(namespace=ns(), deployment_version=V())
        )
    )
    out["set current, other deployment's version"] = await call(
        ws.set_worker_deployment_current_version(
            SetWorkerDeploymentCurrentVersionRequest(namespace=ns(), deployment_name="vd", version="other.b")
        )
    )
    out["set ramping, other deployment's version"] = await call(
        ws.set_worker_deployment_ramping_version(
            SetWorkerDeploymentRampingVersionRequest(namespace=ns(), deployment_name="vd", version="other.b")
        )
    )
    for pct in (-1, 100.5, 101):
        out[f"set ramping, percentage {pct}"] = await call(
            ws.set_worker_deployment_ramping_version(
                SetWorkerDeploymentRampingVersionRequest(
                    namespace=ns(), deployment_name="vd", build_id="b", percentage=pct
                )
            )
        )
    out["set manager, no identity"] = await call(
        ws.set_worker_deployment_manager(
            SetWorkerDeploymentManagerRequest(namespace=ns(), deployment_name="vd", manager_identity="m")
        )
    )
    out["set manager, no identity, unknown namespace"] = await call(
        ws.set_worker_deployment_manager(
            SetWorkerDeploymentManagerRequest(namespace="no-such-namespace", deployment_name="vd")
        )
    )
    out["metadata, no entries"] = await call(
        ws.update_worker_deployment_version_metadata(
            UpdateWorkerDeploymentVersionMetadataRequest(
                namespace=ns(), deployment_version=V(deployment_name="vd", build_id="b")
            )
        )
    )
    out["metadata, unknown version"] = await call(
        ws.update_worker_deployment_version_metadata(
            UpdateWorkerDeploymentVersionMetadataRequest(
                namespace=ns(), deployment_version=V(deployment_name="vd", build_id="b"), remove_entries=["k"]
            )
        )
    )
    out["metadata, no version"] = await call(
        ws.update_worker_deployment_version_metadata(
            UpdateWorkerDeploymentVersionMetadataRequest(namespace=ns(), remove_entries=["k"])
        )
    )
    out["metadata, version string"] = await call(
        ws.update_worker_deployment_version_metadata(
            UpdateWorkerDeploymentVersionMetadataRequest(namespace=ns(), version="vd.b", remove_entries=["k"])
        )
    )
    CC = UpdateWorkerDeploymentVersionComputeConfigRequest
    out["compute config, no version"] = await call(
        ws.update_worker_deployment_version_compute_config(CC(namespace=ns()))
    )
    out["compute config, no build"] = await call(
        ws.update_worker_deployment_version_compute_config(
            CC(namespace=ns(), deployment_version=V(deployment_name="vd"))
        )
    )
    out["compute config, unknown version"] = await call(
        ws.update_worker_deployment_version_compute_config(
            CC(namespace=ns(), deployment_version=V(deployment_name="vd", build_id="b"))
        )
    )
    VC = ValidateWorkerDeploymentVersionComputeConfigRequest
    group = ComputeConfigScalingGroupUpdate(scaling_group=ComputeConfigScalingGroup(task_queue_types=[1]))
    out["validate compute config, nothing"] = await call(
        ws.validate_worker_deployment_version_compute_config(VC(namespace=ns()))
    )
    out["validate compute config, upsert"] = await call(
        ws.validate_worker_deployment_version_compute_config(
            VC(namespace=ns(), compute_config_scaling_groups={"g": group})
        )
    )
    out["validate compute config, upsert for a version"] = await call(
        ws.validate_worker_deployment_version_compute_config(
            VC(
                namespace=ns(),
                deployment_version=V(deployment_name="vd", build_id="b"),
                compute_config_scaling_groups={"g": group},
            )
        )
    )
    out["validate compute config, remove"] = await call(
        ws.validate_worker_deployment_version_compute_config(
            VC(namespace=ns(), compute_config_scaling_groups={"g": group}, remove_compute_config_scaling_groups=["h"])
        )
    )
    # Poll checks of the deployment options.
    out["poll, versioned without build"] = await poll(
        c, "val-tq", WorkerDeploymentOptions(deployment_name="vd", worker_versioning_mode=VERSIONED)
    )
    out["poll, versioned without name"] = await poll(
        c, "val-tq", WorkerDeploymentOptions(build_id="b", worker_versioning_mode=VERSIONED)
    )
    out["activity poll, versioned without build"] = await poll(
        c, "val-tq", WorkerDeploymentOptions(deployment_name="vd", worker_versioning_mode=VERSIONED), kind=ACT
    )
    sticky = TaskQueue(name="val-sticky", kind=TaskQueueKind.TASK_QUEUE_KIND_STICKY)
    out["poll, sticky without normal name"] = await poll(c, "", opts("vd", "b"), tq_msg=sticky)
    out["poll, unversioned options on sticky without normal name"] = await poll(
        c, "", WorkerDeploymentOptions(deployment_name="vd", build_id="b"), tq_msg=sticky
    )
    out["poll, unversioned mode, bad names"] = await poll(
        c, "val-tq", WorkerDeploymentOptions(deployment_name="a.b", build_id="__x")
    )
    out["poll, unversioned mode leaves no deployment"] = await call(
        ws.describe_worker_deployment(DescribeWorkerDeploymentRequest(namespace=ns(), deployment_name="a.b"))
    )
    return out


async def s_create(c):
    """Creating deployments and versions: request ids, tokens, conflicts, metadata."""
    out = {}
    d = D(c, "dep-create")
    r = await d.create_raw(identity="creator", request_id="req-1")
    out["create"] = canon(MessageToDict(r)) if not isinstance(r, dict) else r
    tok = token_of(r)
    out["token shape"] = [len(tok), tok[:1].hex(), tok[-2:].hex()]
    desc = await d.describe_raw()
    out["describe"] = canon(MessageToDict(desc)) if not isinstance(desc, dict) else desc
    out["describe has the create token"] = token_of(desc) == tok
    again = await d.create_raw(identity="other", request_id="req-1")
    out["create, same request id"] = canon(MessageToDict(again)) if not isinstance(again, dict) else again
    out["create, same request id gives the same token"] = token_of(again) == tok
    out["create, other request id"] = await d.create(request_id="req-2")
    out["create, no request id"] = await d.create()
    out["create version"] = await d.create_version("b1", identity="v-creator", request_id="vreq-1")
    out["create version, same request id"] = await d.create_version("b1", identity="x", request_id="vreq-1")
    out["create version, other request id"] = await d.create_version("b1", request_id="vreq-2")
    out["create version, no request id"] = await d.create_version("b1")
    out["create version, compute config"] = await d.create_version(
        "b2", compute_config=ComputeConfig(scaling_groups={"g": ComputeConfigScalingGroup(task_queue_types=[1])})
    )
    out["create version, empty compute config"] = await d.create_version("b3", compute_config=ComputeConfig())
    out["create version, unknown deployment"] = await D(c, "dep-nothing").create_version("b1")
    desc2 = await d.describe_raw()
    out["describe with a version"] = canon(MessageToDict(desc2)) if not isinstance(desc2, dict) else desc2
    out["creating a version keeps the token"] = token_of(desc2) == tok
    out["describe version"] = await d.describe_version("b1")
    out["describe version, stats"] = await d.describe_version("b1", stats=True)
    out["describe version b2 (refused)"] = await d.describe_version("b2")
    out["describe version, version string"] = await call(
        c.workflow_service.describe_worker_deployment_version(
            DescribeWorkerDeploymentVersionRequest(namespace=ns(), version="dep-create.b1")
        )
    )
    out["describe version, colon version string"] = await call(
        c.workflow_service.describe_worker_deployment_version(
            DescribeWorkerDeploymentVersionRequest(namespace=ns(), version="dep-create:b1")
        )
    )
    # A version created with a request id, then routed: the deployment's summary forgets the
    # request id, so creating it again with the same id conflicts.
    out["set current b1"] = await d.set_current("b1", identity="router")
    out["create version again after routing"] = await d.create_version("b1", identity="x", request_id="vreq-1")
    p = lambda s: Payload(metadata={"encoding": b"json/plain"}, data=s.encode())
    out["metadata, remove from none"] = await d.metadata("b1", remove=["nope"], identity="m0")
    out["metadata, upsert"] = await d.metadata("b1", upsert={"a": p('"1"'), "b": p('"2"')}, identity="m1")
    out["metadata, upsert and remove"] = await d.metadata("b1", upsert={"c": p("3")}, remove=["a", "zz"], identity="m2")
    out["metadata, remove all"] = await d.metadata("b1", remove=["b", "c"], identity="m3")
    out["metadata, version string"] = await call(
        c.workflow_service.update_worker_deployment_version_metadata(
            UpdateWorkerDeploymentVersionMetadataRequest(
                namespace=ns(), version="dep-create.b1", upsert_entries={"v": p("4")}, identity="m4"
            )
        )
    )
    out["describe version after metadata"] = await d.describe_version("b1")
    out["describe after metadata"] = await d.describe()
    out["compute config update"] = await call(
        c.workflow_service.update_worker_deployment_version_compute_config(
            UpdateWorkerDeploymentVersionComputeConfigRequest(
                namespace=ns(), deployment_version=d.v("b1"), identity="cc"
            )
        )
    )
    out["validate compute config for the version"] = await call(
        c.workflow_service.validate_worker_deployment_version_compute_config(
            ValidateWorkerDeploymentVersionComputeConfigRequest(namespace=ns(), deployment_version=d.v("b1"))
        )
    )
    out["describe version after compute config"] = await d.describe_version("b1")
    return out


async def s_poll_register(c):
    """Versions registered by polls with deployment options; task queue membership."""
    out = {}
    name = "dep-poll"
    d = D(c, name)
    out["describe before"] = await d.describe()
    out["task queue before"] = await dtq(c, "poll-tq")
    out["poll wf"] = await poll(c, "poll-tq", opts(name, "b1"), identity="w1")
    out["describe after wf poll"] = await d.describe()
    out["describe version after wf poll"] = await d.describe_version("b1", stats=True)
    out["task queue wf"] = await dtq(c, "poll-tq")
    out["task queue activity (not registered)"] = await dtq(c, "poll-tq", ACT)
    out["poll activity"] = await poll(c, "poll-tq", opts(name, "b1"), kind=ACT, identity="w1")
    out["poll activity, other queue"] = await poll(c, "poll-tq2", opts(name, "b1"), kind=ACT, identity="w1")
    out["poll wf again"] = await poll(c, "poll-tq", opts(name, "b1"), identity="w2")
    out["describe version after more polls"] = await d.describe_version("b1")
    out["task queue activity"] = await dtq(c, "poll-tq", ACT)
    out["poll second version"] = await poll(c, "poll-tq", opts(name, "b2"), identity="w3")
    out["describe with two versions"] = await d.describe()
    out["create (auto-created)"] = await d.create(request_id="r")
    out["create version (registered)"] = await d.create_version("b1", request_id="r")
    out["delete version with pollers"] = await d.delete_version("b1", identity="deleter")
    out["delete version with pollers, skip drainage"] = await d.delete_version("b1", skip_drainage=True)
    out["delete deployment with versions"] = await d.delete()
    out["describe after refused deletes"] = await d.describe()
    out["unversioned poll"] = await poll(c, "poll-tq", WorkerDeploymentOptions(deployment_name="dep-unv", build_id="x"))
    out["unversioned poll leaves no deployment"] = await D(c, "dep-unv").describe()
    out["poll, sticky queue with normal name"] = await poll(
        c,
        "",
        opts("dep-sticky", "s1"),
        tq_msg=TaskQueue(name="poll-sticky", kind=TaskQueueKind.TASK_QUEUE_KIND_STICKY, normal_name="poll-tq3"),
    )
    out["sticky poll leaves no deployment"] = await D(c, "dep-sticky").describe()
    # Routing reaches the task queues of the versions it touches.
    out["set current b1"] = await d.set_current("b1", identity="op")
    out["task queue wf, b1 current"] = await dtq(c, "poll-tq")
    out["task queue activity, b1 current"] = await dtq(c, "poll-tq", ACT)
    out["task queue 2 activity, b1 current"] = await dtq(c, "poll-tq2", ACT)
    out["ramp b2"] = await d.set_ramping("b2", 25, identity="op")
    out["task queue wf, b2 ramping"] = await dtq(c, "poll-tq")
    out["task queue 2 activity, b2 ramping (not in b2)"] = await dtq(c, "poll-tq2", ACT)
    out["ramp unversioned"] = await d.set_ramping("", 10, identity="op")
    out["task queue wf, unversioned ramping"] = await dtq(c, "poll-tq")
    out["task queue 2 activity, unversioned ramping"] = await dtq(c, "poll-tq2", ACT)
    out["unset ramp"] = await d.set_ramping("", 0, identity="op")
    out["task queue wf, no ramp"] = await dtq(c, "poll-tq")
    out["current unversioned"] = await d.set_current("", identity="op")
    out["task queue wf, unversioned"] = await dtq(c, "poll-tq")
    out["task queue 2 activity, unversioned"] = await dtq(c, "poll-tq2", ACT)
    out["describe at the end"] = await d.settled(
        lambda x: status_of(x, "b2") == "WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING"
    )
    out["describe version b1 at the end"] = await d.describe_version("b1")
    out["describe version b2 at the end"] = await d.describe_version("b2")
    return out


async def s_routing(c):
    """Current and ramping versions: responses, routing config, revisions, statuses, drainage."""
    out = {}
    d = D(c, "dep-route")
    out["create"] = await d.create(identity="op")
    for b in ("b1", "b2", "b3", "b4"):
        await d.create_version(b, identity="op")
        await asyncio.sleep(0.05)
    out["set current b1"] = await d.set_current("b1", identity="op")
    out["describe, b1 current"] = await d.settled()
    out["describe version b1"] = await d.describe_version("b1")
    r = await d.set_current_raw("b1", identity="op")
    out["set current b1 again"] = canon(MessageToDict(r)) if not isinstance(r, dict) else r
    desc = await d.describe_raw()
    out["no change keeps the token"] = token_of(r) == token_of(desc)
    r2 = await d.set_current_raw("b1", identity="other")
    out["set current b1, other identity"] = canon(MessageToDict(r2)) if not isinstance(r2, dict) else r2
    desc2 = await d.describe_raw()
    out["other identity: new token"] = token_of(r2) == token_of(desc2) and token_of(r2) != token_of(r)
    out["describe after identity change"] = canon(MessageToDict(desc2)) if not isinstance(desc2, dict) else desc2
    out["ramp b2 10%"] = await d.set_ramping("b2", 10, identity="op")
    out["ramp b2 10% again"] = await d.set_ramping("b2", 10, identity="op")
    out["describe, b2 ramping"] = await d.settled()
    out["describe version b2 ramping"] = await d.describe_version("b2")
    out["ramp b2 20%"] = await d.set_ramping("b2", 20, identity="op")
    out["describe version b2 at 20%"] = await d.describe_version("b2")
    out["ramp the current version"] = await d.set_ramping("b1", 5, identity="op")
    out["ramp b3 30% (replaces b2)"] = await d.set_ramping("b3", 30, identity="op")
    out["describe, b3 ramping"] = await d.settled(
        lambda x: status_of(x, "b2") == "WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING"
    )
    out["describe version b2 draining"] = await d.describe_version("b2")
    out["delete current version"] = await d.delete_version("b1", identity="op")
    out["delete ramping version"] = await d.delete_version("b3", identity="op")
    out["delete draining version"] = await d.delete_version("b2", identity="op")
    out["set current b3 (the ramping one)"] = await d.set_current("b3", identity="op")
    out["describe, b3 current"] = await d.settled(
        lambda x: status_of(x, "b1") == "WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING"
    )
    out["describe version b1 draining"] = await d.describe_version("b1")
    out["describe version b3 current"] = await d.describe_version("b3")
    out["ramp unversioned 40%"] = await d.set_ramping("", 40, identity="op")
    out["describe, unversioned ramping"] = await d.settled()
    out["set current unversioned"] = await d.set_current("", identity="op")
    out["describe, unversioned current"] = await d.settled(
        lambda x: status_of(x, "b3") == "WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING"
    )
    out["ramp unversioned while unversioned is current"] = await d.set_ramping("", 5, identity="op")
    out["unset ramp, nothing ramping"] = await d.set_ramping("", 0, identity="op")
    out["unset ramp, nothing ramping, other identity"] = await d.set_ramping("", 0, identity="op2")
    out["ramp b4 (inactive) 50%"] = await d.set_ramping("b4", 50, identity="op")
    out["ramp b4, unknown token"] = await d.set_ramping("b4", 60, identity="op", conflict_token=b"nope")
    desc3 = await d.describe_raw()
    out["ramp b4 60%, current token"] = await d.set_ramping("b4", 60, identity="op", conflict_token=token_of(desc3))
    out["set current, unknown token"] = await d.set_current("b4", identity="op", conflict_token=b"nope")
    desc4 = await d.describe_raw()
    out["set current b4 (ramping), current token"] = await d.set_current(
        "b4", identity="op", conflict_token=token_of(desc4)
    )
    out["describe, b4 current"] = await d.settled()
    out["set current unknown build"] = await d.set_current("b9", identity="op")
    out["ramp unknown build"] = await d.set_ramping("b9", 5, identity="op")
    out["set current unknown build, no pollers allowed"] = await d.set_current(
        "b9", identity="op", allow_no_pollers=True
    )
    out["describe version b9"] = await d.describe_version("b9")
    out["ramp unknown build, no pollers allowed"] = await d.set_ramping("b10", 15, identity="op", allow_no_pollers=True)
    out["describe version b10"] = await d.describe_version("b10")
    out["describe at the end"] = await d.settled(
        lambda x: status_of(x, "b4") == "WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING"
    )
    out["delete draining version, skip drainage"] = await d.delete_version("b2", identity="op", skip_drainage=True)
    out["describe after delete"] = await d.describe()
    out["describe deleted version"] = await d.describe_version("b2")
    # A deployment that doesn't exist yet.
    e = D(c, "dep-route-new")
    out["set current, unknown deployment"] = await e.set_current("b1", identity="op")
    out["ramp, unknown deployment"] = await e.set_ramping("b1", 5, identity="op")
    out["set current, unknown deployment, no pollers allowed"] = await e.set_current(
        "b1", identity="op", allow_no_pollers=True
    )
    out["describe the started deployment"] = await e.settled()
    f = D(c, "dep-route-ramp")
    out["ramp, unknown deployment, no pollers allowed"] = await f.set_ramping(
        "b1", 5, identity="op", allow_no_pollers=True
    )
    out["describe the ramp-started deployment"] = await f.settled()
    g = D(c, "dep-route-unv")
    out["set current unversioned, unknown deployment, no pollers allowed"] = await g.set_current(
        "", identity="op", allow_no_pollers=True
    )
    out["describe the unversioned-started deployment"] = await g.settled()
    h = D(c, "dep-route-stale")
    out["set current, unknown deployment, no pollers allowed, stale token"] = await h.set_current(
        "b1", identity="op", allow_no_pollers=True, conflict_token=b"stale"
    )
    out["describe the deployment the refused update started"] = await h.settled()
    return out


async def s_manager(c):
    """The manager identity: who may change routing and delete versions."""
    out = {}
    d = D(c, "dep-manager")
    out["set manager, unknown deployment"] = await d.set_manager("alice", self_=True)
    await d.create(identity="op")
    await d.create_version("b1")
    await d.create_version("b2")
    out["set manager self"] = await d.set_manager("alice", self_=True)
    out["describe"] = await d.describe()
    out["set manager self again"] = await d.set_manager("alice", self_=True)
    out["set manager, unknown token"] = await d.set_manager("bob", manager="bob", conflict_token=b"nope")
    out["set current by someone else"] = await d.set_current("b1", identity="bob")
    out["ramp by someone else"] = await d.set_ramping("b1", 5, identity="bob")
    out["delete version by someone else"] = await d.delete_version("b2", identity="bob")
    out["set current by the manager"] = await d.set_current("b1", identity="alice")
    desc = await d.describe_raw()
    out["set manager to bob, current token"] = await d.set_manager(
        "alice", manager="bob", conflict_token=token_of(desc)
    )
    out["delete version by alice"] = await d.delete_version("b2", identity="alice")
    out["delete version by bob"] = await d.delete_version("b2", identity="bob")
    out["unset manager"] = await d.set_manager("carol", manager="")
    out["unset manager again"] = await d.set_manager("carol", manager="")
    out["set manager, no choice given"] = await d.set_manager("dave")
    out["describe at the end"] = await d.describe()
    # Back-to-back changes get different tokens.
    r1 = await d.set_current_raw("b1", identity="carol")
    r2 = await raw(
        c.workflow_service.set_worker_deployment_manager(
            SetWorkerDeploymentManagerRequest(
                namespace=ns(), deployment_name=d.name, identity="carol", manager_identity="erin"
            )
        )
    )
    out["routing change then manager change: tokens differ"] = (
        not isinstance(r1, dict) and not isinstance(r2, dict) and token_of(r1) != token_of(r2)
    )
    return out


async def s_delete(c):
    """Deleting versions and deployments; creating them again."""
    out = {}
    d = D(c, "dep-delete")
    await d.create(identity="op", request_id="first")
    await d.create_version("b1", identity="op")
    await d.create_version("b2", identity="op")
    out["delete version not in deployment"] = await d.delete_version("b9", identity="op")
    out["delete version"] = await d.delete_version("b1", identity="op")
    out["delete version again"] = await d.delete_version("b1", identity="op")
    out["describe deleted version"] = await d.describe_version("b1")
    out["metadata of deleted version"] = await d.metadata("b1", remove=["k"])
    out["compute config of deleted version"] = await call(
        c.workflow_service.update_worker_deployment_version_compute_config(
            UpdateWorkerDeploymentVersionComputeConfigRequest(namespace=ns(), deployment_version=d.v("b1"))
        )
    )
    out["delete deployment with a version"] = await d.delete()
    out["delete version without identity"] = await d.delete_version("b2")
    out["describe, no versions"] = await d.describe()
    out["delete deployment"] = await d.delete(identity="op")
    out["describe deleted deployment"] = await d.describe()
    out["delete deployment again"] = await d.delete()
    out["create version in deleted deployment"] = await d.create_version("b3")
    out["set current in deleted deployment"] = await d.set_current("", identity="op")
    out["set manager in deleted deployment"] = await d.set_manager("x", self_=True)
    out["create again, first request id"] = await d.create(identity="op2", request_id="first")
    out["describe recreated"] = await d.describe()
    out["delete version string form"] = await call(
        c.workflow_service.delete_worker_deployment_version(
            DeleteWorkerDeploymentVersionRequest(namespace=ns(), version="dep-delete.b1", identity="op")
        )
    )
    # Registered by a poll, deleted, registered again by the next poll.
    e = D(c, "dep-delete-poll")
    await poll(c, "delete-tq", opts("dep-delete-poll", "p1"), identity="w")
    await poll(c, "delete-tq", opts("dep-delete-poll", "p2"), identity="w")
    out["delete polled version"] = await e.delete_version("p1", identity="op")
    out["describe polled deployment"] = await e.describe()
    # A poller without an identity isn't recorded, so it doesn't stop the delete.
    await poll(c, "delete-tq2", opts("dep-delete-poll", "p3"), identity="")
    out["delete version polled without identity"] = await e.delete_version("p3", identity="op")
    return out


async def s_list(c):
    """Listing deployments: order (latest change first), summaries, paging."""
    n = await ready_namespace(c)
    NAMESPACES[n] = "<list-ns>"
    ws = c.workflow_service
    out = {}
    L = lambda **kw: call(ws.list_worker_deployments(ListWorkerDeploymentsRequest(namespace=n, **kw)))
    out["list empty"] = await L()
    a, b, cc = D(c, "list-a", n), D(c, "list-b", n), D(c, "list-c", n)
    await a.create(identity="op")
    await a.create_version("a1")
    await a.set_current("a1", identity="op")
    await asyncio.sleep(1.5)
    await b.create(identity="op")
    await b.create_version("b1")
    await b.create_version("b2")
    await b.set_current("b1", identity="op")
    await b.set_ramping("b2", 50, identity="op")
    await asyncio.sleep(1.5)
    await cc.create(identity="op")

    async def listed(want: int, **kw):
        r = None
        for _ in range(40):
            r = await L(**kw)
            if len(r.get("workerDeployments", [])) >= want:
                return r
            await asyncio.sleep(0.5)
        return r

    full = await listed(3)
    out["list"] = full
    out["names"] = [x["name"] for x in full.get("workerDeployments", [])]
    raw2 = await raw(ws.list_worker_deployments(ListWorkerDeploymentsRequest(namespace=n, page_size=2)))
    if isinstance(raw2, dict):
        out["page of 2"] = raw2
    else:
        out["page of 2"] = [x.name for x in raw2.worker_deployments]
        out["page of 2 has a token"] = bool(raw2.next_page_token)
        nxt = await raw(
            ws.list_worker_deployments(
                ListWorkerDeploymentsRequest(namespace=n, page_size=2, next_page_token=raw2.next_page_token)
            )
        )
        out["second page"] = nxt if isinstance(nxt, dict) else [x.name for x in nxt.worker_deployments]
        out["second page has a token"] = (not isinstance(nxt, dict)) and bool(nxt.next_page_token)
    raw3 = await raw(ws.list_worker_deployments(ListWorkerDeploymentsRequest(namespace=n, page_size=3)))
    if not isinstance(raw3, dict):
        out["full page has a token"] = bool(raw3.next_page_token)
        last = await raw(
            ws.list_worker_deployments(
                ListWorkerDeploymentsRequest(namespace=n, page_size=3, next_page_token=raw3.next_page_token)
            )
        )
        out["page after the last"] = last if isinstance(last, dict) else [x.name for x in last.worker_deployments]
    out["bad page token"] = await L(next_page_token=b"xyz")
    # A change moves a deployment to the front.
    await asyncio.sleep(1.5)
    await a.set_manager("op", self_=True)
    moved = None
    for _ in range(40):
        moved = await L()
        if [x["name"] for x in moved.get("workerDeployments", [])][:1] == ["list-a"]:
            break
        await asyncio.sleep(0.5)
    out["names after a change"] = [x["name"] for x in moved.get("workerDeployments", [])]
    await asyncio.sleep(1.5)
    await cc.delete()
    gone = None
    for _ in range(40):
        gone = await L()
        if len(gone.get("workerDeployments", [])) == 2:
            break
        await asyncio.sleep(0.5)
    out["names after a delete"] = [x["name"] for x in gone.get("workerDeployments", [])]
    return out


async def s_drain(c):
    """A version that stops being current drains, and is drained once the grace period passes
    with no pinned workflows."""
    out = {}
    d = D(c, "dep-drain")
    await d.create(identity="op")
    await d.create_version("b1")
    await d.create_version("b2")
    await d.set_current("b1", identity="op")
    await d.set_current("b2", identity="op")
    out["describe, b1 draining"] = await d.settled(
        lambda x: status_of(x, "b1") == "WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING"
    )
    out["describe version b1 draining"] = await d.describe_version("b1")
    out["delete draining version"] = await d.delete_version("b1", identity="op")
    t0 = time.monotonic()
    drained = None
    while time.monotonic() - t0 < 300:
        drained = await d.describe()
        if status_of(drained, "b1") == "WORKER_DEPLOYMENT_VERSION_STATUS_DRAINED":
            break
        await asyncio.sleep(5)
    out["drained after the grace period"] = 170 < time.monotonic() - t0 < 260
    out["describe, b1 drained"] = drained
    out["describe version b1 drained"] = await d.describe_version("b1")
    out["set current b1 again (drained)"] = await d.set_current("b1", identity="op")
    out["describe, b1 current again"] = await d.settled(
        lambda x: status_of(x, "b2") == "WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING"
    )
    out["describe version b1 current again"] = await d.describe_version("b1")
    out["ramp b2 back"] = await d.set_ramping("b2", 10, identity="op")
    out["describe version b2 ramping again"] = await d.describe_version("b2")
    return out


async def s_limits(c):
    """The Go server's limits: deployments per namespace, versions per deployment, task queues
    per version."""
    n = await ready_namespace(c)
    NAMESPACES[n] = "<limits-ns>"
    out = {}
    # 100 deployments per namespace.
    for i in range(0, 100, 10):
        await asyncio.gather(*[D(c, f"lim-{j:03}", n).create() for j in range(i, i + 10)])
    out["101st deployment"] = await D(c, "lim-extra", n).create()
    out["101st deployment from a poll"] = await poll(c, "lim-tq", opts("lim-extra", "b"), namespace=n, timeout=10)
    out["101st deployment, no pollers allowed"] = await D(c, "lim-extra", n).set_current(
        "b", identity="op", allow_no_pollers=True
    )
    out["delete one"] = await D(c, "lim-000", n).delete()
    out["create after a delete"] = await D(c, "lim-extra", n).create()
    out["describe it"] = await D(c, "lim-extra", n).describe()
    # 100 versions per deployment: the oldest deletable version makes room.
    big = D(c, "lim-001", n)
    for i in range(100):
        await big.create_version(f"v{i:03}")
    first = await big.describe()
    out["100 versions"] = len(summaries(first))
    await big.set_current("v000", identity="op")
    out["101st version"] = await big.create_version("v100")
    after = await big.describe()
    out["after the 101st version"] = [len(summaries(after)), sorted(summaries(after))[:3]]
    out["101st version from a poll"] = await poll(c, "lim-v-tq", opts("lim-001", "v101"), namespace=n, timeout=10)
    after2 = await big.describe()
    out["after the polled version"] = [len(summaries(after2)), sorted(summaries(after2))[:3]]

    # 100 task queues per version.
    async def reg(tq: str, build: str, name: str):
        for _ in range(5):
            r = await poll(c, tq, opts(name, build), namespace=n, timeout=20, identity="lim-w")
            if r == {}:
                return r
        return r

    tqs = await asyncio.gather(*[reg(f"lim-q{i:03}", "t1", "lim-002") for i in range(100)])
    out["100 task queues registered"] = sum(1 for r in tqs if r == {})
    out["101st task queue"] = await poll(c, "lim-q100", opts("lim-002", "t1"), namespace=n, timeout=10)
    ver = await D(c, "lim-002", n).describe_version("t1")
    out["task queues in the version"] = len(ver.get("workerDeploymentVersionInfo", {}).get("taskQueueInfos", []))
    out["another type of a registered queue"] = await poll(
        c, "lim-q000", opts("lim-002", "t1"), namespace=n, timeout=3, kind=ACT, identity="lim-w"
    )
    # 100 versions that all have pollers: nothing can make room.
    vs = await asyncio.gather(*[reg("lim-pq", f"p{i:03}", "lim-003") for i in range(100)])
    out["100 polled versions registered"] = sum(1 for r in vs if r == {})
    # The Go server tries (and fails) to delete each of the 100 versions first, one at a time.
    out["101st polled version"] = await poll(c, "lim-pq", opts("lim-003", "p100"), namespace=n, timeout=60)
    out["101st created version"] = await D(c, "lim-003", n).create_version("p101")
    return out


# Run one after another (the Go server double-applies routing updates more often under load),
# next to the two that mostly wait: drainage (minutes) and listing (its own namespace).
SEQUENTIAL = [s_create, s_manager, s_delete, s_routing, s_poll_register, s_validation, s_limits]
CONCURRENT = [s_drain, s_list]
SCENARIOS = SEQUENTIAL + CONCURRENT


async def main(addr: str) -> None:
    global SCENARIOS
    only = os.environ.get("ONLY")
    if only:
        SCENARIOS = [s for s in SCENARIOS if s.__name__[2:] in only.split(",")]
    c = await Client.connect(addr)
    wp.NS = await ready_namespace(c)
    NAMESPACES[wp.NS] = "<ns>"
    out = {}

    async def chain():
        res = []
        for s in [s for s in SEQUENTIAL if s in SCENARIOS]:
            try:
                res.append(await s(c))
            except Exception as e:  # noqa: BLE001
                res.append(e)
        return res

    concurrent = [s for s in CONCURRENT if s in SCENARIOS]
    got = await asyncio.gather(chain(), *[s(c) for s in concurrent], return_exceptions=True)
    ran = [s for s in SEQUENTIAL if s in SCENARIOS] + concurrent
    results = list(got[0]) + list(got[1:])
    for s, res in zip(ran, results):
        name = s.__name__[2:]
        if isinstance(res, BaseException):
            # Never let a script error pass as a match: the address differs between servers.
            out[name] = {"error": f"{type(res).__name__}: {res}", "server": addr}
        else:
            for k, v in res.items():
                out[f"{name} / {k}"] = v
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
