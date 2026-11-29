"""Deprecated worker-versioning parity check: the build-id compatibility (V1), versioning rules
(V2) and pre-release Deployment operations, with those features at their production defaults
(off), driven with raw API calls and printed as JSON so the Go Temporal server and
rustify-temporal can be compared.

The Go server runs with e2e/versioning_legacy_parity.dynamicconfig.yaml (picked up by
scripts/namespace-parity.sh), which turns frontend.workerVersioningDataAPIs,
frontend.workerVersioningRuleAPIs and system.enableDeployments off again where the development
config turns them on. Every operation is called on a live, an empty, a missing, a too-long, a
deprecated and a deleted namespace, with valid and invalid requests, to pin down which checks run
before the feature check.

A scenario that fails in the script records the server address in its error, so it can never
pass as a match.

Usage: python e2e/versioning_legacy_parity.py HOST:PORT
"""

import asyncio
import json
import re
import sys
import uuid
from datetime import timedelta

from google.protobuf.duration_pb2 import Duration
from temporalio.api.deployment.v1 import Deployment, UpdateDeploymentMetadata
from temporalio.api.enums.v1 import NamespaceState, TaskReachability
from temporalio.api.namespace.v1 import UpdateNamespaceInfo
from temporalio.api.taskqueue.v1 import BuildIdAssignmentRule, CompatibleBuildIdRedirectRule
from temporalio.api.workflowservice.v1 import (
    DeprecateNamespaceRequest,
    DescribeDeploymentRequest,
    DescribeNamespaceRequest,
    GetCurrentDeploymentRequest,
    GetDeploymentReachabilityRequest,
    GetWorkerBuildIdCompatibilityRequest,
    GetWorkerTaskReachabilityRequest,
    GetWorkerVersioningRulesRequest,
    ListDeploymentsRequest,
    RegisterNamespaceRequest,
    SetCurrentDeploymentRequest,
    UpdateNamespaceRequest,
    UpdateWorkerBuildIdCompatibilityRequest,
    UpdateWorkerVersioningRulesRequest,
)
from temporalio.client import Client
from temporalio.service import RPCError


def secs(s: float) -> Duration:
    d = Duration()
    d.FromTimedelta(timedelta(seconds=s))
    return d


def norm(msg: str) -> str:
    """Go's protobuf text varies per build: a non-breaking space after 'proto:', double spaces."""
    msg = msg.replace(" ", " ")
    return re.sub(r" {2,}", " ", msg)


async def call(fn, req):
    """The outcome of one call: OK with the response, or the error code and message."""
    try:
        resp = await fn(req)
        return ["OK", str(resp)]
    except RPCError as e:
        return [e.status.name, norm(e.message)]


def ops(ws, ns: str) -> dict:
    """Each operation with a valid request on namespace `ns`."""
    dep = Deployment(series_name="series", build_id="b1")
    return {
        "GetWorkerBuildIdCompatibility": (
            ws.get_worker_build_id_compatibility,
            GetWorkerBuildIdCompatibilityRequest(namespace=ns, task_queue="tq"),
        ),
        "UpdateWorkerBuildIdCompatibility": (
            ws.update_worker_build_id_compatibility,
            UpdateWorkerBuildIdCompatibilityRequest(
                namespace=ns, task_queue="tq", add_new_build_id_in_new_default_set="b1"
            ),
        ),
        "GetWorkerVersioningRules": (
            ws.get_worker_versioning_rules,
            GetWorkerVersioningRulesRequest(namespace=ns, task_queue="tq"),
        ),
        "UpdateWorkerVersioningRules": (
            ws.update_worker_versioning_rules,
            UpdateWorkerVersioningRulesRequest(
                namespace=ns,
                task_queue="tq",
                insert_assignment_rule=UpdateWorkerVersioningRulesRequest.InsertBuildIdAssignmentRule(
                    rule_index=0, rule=BuildIdAssignmentRule(target_build_id="b1")
                ),
            ),
        ),
        "GetWorkerTaskReachability": (
            ws.get_worker_task_reachability,
            GetWorkerTaskReachabilityRequest(namespace=ns, build_ids=["b1"], task_queues=["tq"]),
        ),
        "DescribeDeployment": (ws.describe_deployment, DescribeDeploymentRequest(namespace=ns, deployment=dep)),
        "ListDeployments": (ws.list_deployments, ListDeploymentsRequest(namespace=ns, page_size=10)),
        "GetCurrentDeployment": (
            ws.get_current_deployment,
            GetCurrentDeploymentRequest(namespace=ns, series_name="series"),
        ),
        "SetCurrentDeployment": (
            ws.set_current_deployment,
            SetCurrentDeploymentRequest(namespace=ns, deployment=dep, identity="me"),
        ),
        "GetDeploymentReachability": (
            ws.get_deployment_reachability,
            GetDeploymentReachabilityRequest(namespace=ns, deployment=dep),
        ),
    }


async def every_op(ws, ns: str) -> dict:
    return {name: await call(fn, req) for name, (fn, req) in ops(ws, ns).items()}


async def new_ns(ws, label: str) -> str:
    name = f"vlegacy-{label}-{uuid.uuid4().hex[:6]}"
    await ws.register_namespace(
        RegisterNamespaceRequest(namespace=name, workflow_execution_retention_period=secs(24 * 3600))
    )
    for _ in range(120):
        try:
            await ws.describe_namespace(DescribeNamespaceRequest(namespace=name))
            break
        except RPCError:
            await asyncio.sleep(0.5)
    await asyncio.sleep(1)
    return name


async def s_live_namespace(c):
    ws = c.workflow_service
    ns = await new_ns(ws, "live")
    return await every_op(ws, ns)


async def s_empty_namespace(c):
    return await every_op(c.workflow_service, "")


async def s_missing_namespace(c):
    return await every_op(c.workflow_service, "vlegacy-no-such-namespace")


async def s_long_namespace(c):
    return await every_op(c.workflow_service, "n" * 300)


async def s_deprecated_namespace(c):
    ws = c.workflow_service
    ns = await new_ns(ws, "deprecated")
    await ws.deprecate_namespace(DeprecateNamespaceRequest(namespace=ns))
    await asyncio.sleep(12)  # the Go server's namespace cache
    return await every_op(ws, ns)


async def s_deleted_namespace(c):
    ws = c.workflow_service
    ns = await new_ns(ws, "deleted")
    await ws.update_namespace(
        UpdateNamespaceRequest(
            namespace=ns, update_info=UpdateNamespaceInfo(state=NamespaceState.NAMESPACE_STATE_DELETED)
        )
    )
    await asyncio.sleep(12)  # the Go server's namespace cache
    return await every_op(ws, ns)


async def s_invalid_requests(c):
    """Requests the feature, if it were on, would reject: the feature check answers first, or a
    check that runs before it does."""
    ws = c.workflow_service
    ns = await new_ns(ws, "invalid")
    long_tq = "q" * 1001
    long_id = "b" * 300
    cases = {
        "compat get, no task queue": (
            ws.get_worker_build_id_compatibility,
            GetWorkerBuildIdCompatibilityRequest(namespace=ns),
        ),
        "compat get, long task queue": (
            ws.get_worker_build_id_compatibility,
            GetWorkerBuildIdCompatibilityRequest(namespace=ns, task_queue=long_tq, max_sets=-1),
        ),
        "compat get, reserved task queue": (
            ws.get_worker_build_id_compatibility,
            GetWorkerBuildIdCompatibilityRequest(namespace=ns, task_queue="/_sys/tq/1"),
        ),
        "compat update, no operation": (
            ws.update_worker_build_id_compatibility,
            UpdateWorkerBuildIdCompatibilityRequest(namespace=ns, task_queue="tq"),
        ),
        "compat update, long build id": (
            ws.update_worker_build_id_compatibility,
            UpdateWorkerBuildIdCompatibilityRequest(
                namespace=ns, task_queue="tq", add_new_build_id_in_new_default_set=long_id
            ),
        ),
        "compat update, empty build id": (
            ws.update_worker_build_id_compatibility,
            UpdateWorkerBuildIdCompatibilityRequest(namespace=ns, task_queue="tq", promote_set_by_build_id=""),
        ),
        "compat update, no task queue": (
            ws.update_worker_build_id_compatibility,
            UpdateWorkerBuildIdCompatibilityRequest(namespace=ns, add_new_build_id_in_new_default_set="b1"),
        ),
        "compat update, compatible with itself": (
            ws.update_worker_build_id_compatibility,
            UpdateWorkerBuildIdCompatibilityRequest(
                namespace=ns,
                task_queue="tq",
                add_new_compatible_build_id=UpdateWorkerBuildIdCompatibilityRequest.AddNewCompatibleVersion(
                    new_build_id="b1", existing_compatible_build_id="b1"
                ),
            ),
        ),
        "rules get, no task queue": (
            ws.get_worker_versioning_rules,
            GetWorkerVersioningRulesRequest(namespace=ns),
        ),
        "rules get, long task queue": (
            ws.get_worker_versioning_rules,
            GetWorkerVersioningRulesRequest(namespace=ns, task_queue=long_tq),
        ),
        "rules update, no operation": (
            ws.update_worker_versioning_rules,
            UpdateWorkerVersioningRulesRequest(namespace=ns, task_queue="tq"),
        ),
        "rules update, long build id": (
            ws.update_worker_versioning_rules,
            UpdateWorkerVersioningRulesRequest(
                namespace=ns,
                task_queue="tq",
                add_compatible_redirect_rule=UpdateWorkerVersioningRulesRequest.AddCompatibleBuildIdRedirectRule(
                    rule=CompatibleBuildIdRedirectRule(source_build_id=long_id, target_build_id="b2")
                ),
            ),
        ),
        "rules update, bad conflict token": (
            ws.update_worker_versioning_rules,
            UpdateWorkerVersioningRulesRequest(
                namespace=ns,
                task_queue="tq",
                conflict_token=b"nonsense",
                commit_build_id=UpdateWorkerVersioningRulesRequest.CommitBuildId(target_build_id="b1"),
            ),
        ),
        "rules update, no task queue": (
            ws.update_worker_versioning_rules,
            UpdateWorkerVersioningRulesRequest(
                namespace=ns, commit_build_id=UpdateWorkerVersioningRulesRequest.CommitBuildId(target_build_id="b1")
            ),
        ),
        "reachability, no build ids": (
            ws.get_worker_task_reachability,
            GetWorkerTaskReachabilityRequest(namespace=ns),
        ),
        "reachability, too many build ids": (
            ws.get_worker_task_reachability,
            GetWorkerTaskReachabilityRequest(namespace=ns, build_ids=[f"b{i}" for i in range(20)]),
        ),
        "reachability, long build id": (
            ws.get_worker_task_reachability,
            GetWorkerTaskReachabilityRequest(namespace=ns, build_ids=[long_id]),
        ),
        "reachability, unversioned without queue": (
            ws.get_worker_task_reachability,
            GetWorkerTaskReachabilityRequest(namespace=ns, build_ids=[""]),
        ),
        "reachability, long task queue": (
            ws.get_worker_task_reachability,
            GetWorkerTaskReachabilityRequest(namespace=ns, build_ids=["b1"], task_queues=[long_tq]),
        ),
        "reachability, closed workflows": (
            ws.get_worker_task_reachability,
            GetWorkerTaskReachabilityRequest(
                namespace=ns,
                build_ids=["b1", ""],
                task_queues=["tq", "tq2"],
                reachability=TaskReachability.TASK_REACHABILITY_CLOSED_WORKFLOWS,
            ),
        ),
        "describe deployment, no deployment": (
            ws.describe_deployment,
            DescribeDeploymentRequest(namespace=ns),
        ),
        "list deployments, bad page token": (
            ws.list_deployments,
            ListDeploymentsRequest(namespace=ns, page_size=-1, next_page_token=b"nonsense", series_name="s"),
        ),
        "current deployment, no series": (
            ws.get_current_deployment,
            GetCurrentDeploymentRequest(namespace=ns),
        ),
        "set current deployment, no deployment": (
            ws.set_current_deployment,
            SetCurrentDeploymentRequest(namespace=ns),
        ),
        "set current deployment, metadata": (
            ws.set_current_deployment,
            SetCurrentDeploymentRequest(
                namespace=ns,
                deployment=Deployment(series_name="s", build_id="b"),
                update_metadata=UpdateDeploymentMetadata(remove_entries=["k"]),
            ),
        ),
        "deployment reachability, empty deployment": (
            ws.get_deployment_reachability,
            GetDeploymentReachabilityRequest(namespace=ns, deployment=Deployment()),
        ),
    }
    return {name: await call(fn, req) for name, (fn, req) in cases.items()}


async def s_refused_updates_change_nothing(c):
    """A refused update leaves nothing behind: reads still answer the same afterwards."""
    ws = c.workflow_service
    ns = await new_ns(ws, "nochange")
    out = {}
    for name, (fn, req) in ops(ws, ns).items():
        if name.startswith(("Update", "Set")):
            out[f"{name} twice"] = [await call(fn, req), await call(fn, req)]
    for name, res in (await every_op(ws, ns)).items():
        out[f"{name} afterwards"] = res
    return out


SCENARIOS = [
    s_live_namespace,
    s_empty_namespace,
    s_missing_namespace,
    s_long_namespace,
    s_deprecated_namespace,
    s_deleted_namespace,
    s_invalid_requests,
    s_refused_updates_change_nothing,
]


async def main(addr: str) -> None:
    c = await Client.connect(addr)
    out = {}
    results = await asyncio.gather(*[s(c) for s in SCENARIOS], return_exceptions=True)
    for s, res in zip(SCENARIOS, results):
        name = s.__name__[2:]
        if isinstance(res, BaseException):
            # The address makes a script failure differ between the servers: never a match.
            out[name] = {"error": f"{type(res).__name__}: {res}", "server": addr}
        else:
            for k, v in res.items():
                out[f"{name} / {k}"] = v
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
