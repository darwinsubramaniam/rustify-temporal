"""Write PARITY.md: every operation of the Go Temporal server's public APIs, and whether
rustify-temporal has it, plus the server features that aren't API operations.

Usage: python3 scripts/parity.py [path/to/temporal-go-source] > PARITY.md

Operations come from the vendored protos (and the Go repo's internal admin proto when given);
"implemented" means src/service.rs handles the method. The notes below say where an implemented
operation is only partly there.
"""

import re
import sys
from collections import OrderedDict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
GO_SRC = Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT.parent / "temporal"


def rpcs(path: Path) -> list[str]:
    return re.findall(r"\brpc\s+(\w+)\s*\(", path.read_text())


def snake(name: str) -> str:
    return re.sub(r"(?<!^)(?=[A-Z])", "_", name).lower()


implemented = set(re.findall(r"async fn (\w+)\(", (ROOT / "src/service.rs").read_text()))

# Where an implemented operation is only partly there.
PARTIAL = {
    "StartWorkflowExecution": "No cron schedules, eager workflow start, completion callbacks, versioning override or request links.",
    "SignalWithStartWorkflowExecution": "Same limits as StartWorkflowExecution.",
    "DescribeTaskQueue": "Matches the Go server (264-step check) in legacy and enhanced modes: pollers, backlog stats by priority, effective rate limit, config, task reachability, its 5 s cache. One queue stands for the Go server's 4 partitions (pollers and backlog show on the root); versioning info (current and ramping version) comes from the worker deployments the queue is in, as on the Go server (370-step deployment check), but per-version stats are missing (tasks aren't routed by version yet); the legacy status' read/ack levels are 0.",
    "ListArchivedWorkflowExecutions": "Answers like a Go server whose namespaces have visibility archival off (archival isn't supported).",
    "DescribeWorkflowExecution": "No callbacks, pending Nexus operations or versioning info.",
    "RespondWorkflowTaskCompleted": "Matches the Go server (67-step and 101-step checks), including update messages, eager activities, size limits and retries; Nexus commands belong to that missing area.",
    "PollWorkflowTaskQueue": "Matches the Go server (67-step and 101-step checks), including update messages. Versioned deployment options register the version on the queue like the Go server (370-step deployment check), but tasks aren't routed by version yet; poller autoscaling hints are missing.",
    "PollActivityTaskQueue": "Versioned deployment options register the version on the queue (370-step deployment check), but tasks aren't routed by version yet; no poller autoscaling hints; worker-set rates are reported (DescribeTaskQueue) but not enforced.",
    "RecordActivityTaskHeartbeat": "Never reports activity paused or reset (those features are missing).",
    "RecordActivityTaskHeartbeatById": "Same as RecordActivityTaskHeartbeat.",
    "GetSystemInfo": "Reports the capabilities this server has (no Nexus, eager start, versioning).",
    "GetClusterInfo": "Fixed single-cluster answer.",
    "ResetWorkflowExecution": "Matches the Go server (137-step check): reset points, failed task, re-applied signals, updates, options and child results, request-id dedupe, exclude types, post-reset options. Children still running report to the old run.",
    "UpdateWorkflowExecutionOptions": "Priority, with the Go server's mask merging and checks. Versioning overrides are refused (worker versioning is missing); time skipping is off, as on the Go server by default.",
    "PauseWorkflowExecution": "Answers like a Go server with workflow pause turned off (its default).",
    "UnpauseWorkflowExecution": "Answers like a Go server with workflow pause turned off (its default): no workflow is ever paused.",
    "UpdateWorkflowExecution": "Matches the Go server (101-step check): accept/reject/complete, speculative tasks, wait stages, limits, aborts on close. No completion callbacks (a Nexus feature).",
    "CreateSchedule": "Matches the Go server (224-step check): validation, canonical specs, request-id dedupe, initial patch. Search attributes are kept but not checked against registered ones (custom search attributes are a missing area); the scheduler is not visible as a `temporal-sys-scheduler:` workflow.",
    "UpdateSchedule": "Matches the Go server (224-step check): conflict tokens, policy and spec changes, memo updates refused as for workflow-backed schedules. Search attributes are not checked against registered ones.",
    "ListSchedules": "Filters on ScheduleId and TemporalSchedulePaused (= / !=, AND, OR, parentheses), paging; no custom search attributes.",
    "CountSchedules": "Same filters as ListSchedules; no GROUP BY.",
    "ShutdownWorker": "Matches the Go server (264-step check): the worker's polls end and are refused for 30 s, it leaves the poller list, its last heartbeat is recorded, its sticky queue's pollers are forgotten. New sticky tasks still wait for the sticky timeout instead of moving to the normal queue at once.",
    "UpdateTaskQueueConfig": "Matches the Go server (264-step check): validation, queue and fairness-key rate limits, fairness weight overrides, update metadata; persisted. The rates show in DescribeTaskQueue but dispatch is not throttled by them yet.",
    "FetchWorkerConfig": "Answers like a Go server with worker commands turned off (its default).",
    "UpdateWorkerConfig": "Answers like a Go server with worker commands turned off (its default).",
    "PollWorkflowExecutionTimeSkipping": "Answers like a Go server with time skipping turned off (its default).",
    "SetWorkerDeploymentCurrentVersion": "Matches the Go server (370-step check): routing config with revision numbers, conflict tokens, no-change answers, manager identity, allow-no-pollers, version statuses and drainage, propagation to the task queues of the versions involved. Tasks aren't routed by version yet, so the missing-task-queue check never finds work for a version's queue.",
    "SetWorkerDeploymentRampingVersion": "Matches the Go server (370-step check): ramping a version or unversioned, percentage changes, unsetting, the same checks as setting the current version. Tasks aren't routed by version yet (ramps don't split work), so the missing-task-queue check never finds work for a version's queue.",
    "DescribeWorkerDeploymentVersion": "Matches the Go server (370-step check): status, routing times, task queues, drainage, metadata, last modifier. Task queue stats are always empty: tasks aren't routed to version queues yet.",
    "DeleteWorkerDeploymentVersion": "Matches the Go server (370-step check): current/ramping, draining (unless skipped), active pollers and manager checks, removal from the version's task queues. Drainage ends after the Go grace period (3 minutes) as no workflow can be pinned to a version yet.",
    "UpdateWorkerDeploymentVersionComputeConfig": "Answers like a Go server with the worker controller off (`workercontroller.enabled`, its default).",
    "ValidateWorkerDeploymentVersionComputeConfig": "Answers like a Go server with the worker controller off (`workercontroller.enabled`, its default).",
    "StartBatchOperation": "Matches the Go server (153-step check): every workflow operation (terminate, cancel, signal, delete, reset, workflow options), selection by query, executions or target executions, its validation and errors, the 1-job-per-namespace limit, rate limit and concurrency, progress, restart. Reset-activities and activity-options batches count runs like the Go server but leave their activities unchanged (activity reset and options belong to the missing activity-control area); standalone-activity operations are refused, as by default.",
}

# Notes for operations that match the Go server.
NOTES = {
    "RegisterNamespace": "Same validation as the Go server (retention of at least 1 hour, cluster names). Global namespaces are refused and archival stays off, as on a Go server without them enabled.",
    "UpdateNamespace": "Description, owner, data, state changes, retention, bad binaries (max 10), aliases, replication checks; promotion refused as on a single-cluster Go server.",
    "ListNamespaces": "Paging and the include-deleted filter.",
    "DescribeNamespace": "By name or id.",
    "DeprecateNamespace": "New workflows are refused; running ones carry on.",
    "RespondWorkflowTaskFailed": "Retries are transient (not written to history) like the Go server.",
    "ResetStickyTaskQueue": "A waiting sticky task moves to the normal queue.",
    "GetWorkflowExecutionHistory": "Paged by history batches like the Go server (137-step check), long-poll and close-event filter. No raw history blobs or archival (both off on the Go server by default).",
    "GetWorkflowExecutionHistoryReverse": "Paged by batches from the end, like the Go server.",
    "DeleteWorkflowExecution": "Running runs are terminated first. Closed runs are removed right away (the Go server takes about 30 s).",
    "ExecuteMultiOperation": "Update-with-start, matching the Go server (137-step check): start or reuse, answers from history, per-operation errors.",
    "PollWorkflowExecutionUpdate": "Matches the Go server (101-step check).",
    "DescribeSchedule": "Matches the Go server (224-step check): canonical spec, policies with defaults, recent and future actions, running workflows checked live, conflict token.",
    "PatchSchedule": "Trigger (fixed or current time), backfills (ten per pass), pause and unpause, as on the Go server (224-step check).",
    "DeleteSchedule": "The started workflows keep running; the id can be reused. Matches the Go server (224-step check).",
    "ListScheduleMatchingTimes": "Calendars, cron strings, intervals, time zones and DST, exclusions, start/end times and the Go server's deterministic jitter (224-step check). A search past 200,000 excluded times stops with Go's spec-limit error (Go's own limit is off by default).",
    "RecordWorkerHeartbeat": "Kept in memory like the Go server: workers expire 5 minutes after their last heartbeat, a shutdown heartbeat removes them.",
    "ListWorkers": "Same query language as the Go server (fields, operators, its syntax errors and nesting/depth limits), paging, system workers; entries expire on a timer and are capped at 1,000,000 like the Go registry.",
    "CountWorkers": "Same query language as ListWorkers.",
    "DescribeWorker": "By worker instance key.",
    "ListTaskQueuePartitions": "The Go server's 4 partitions per queue, all owned by this server.",
    "ListWorkflowExecutions": "The Go SQL visibility query language, matching the Go server (408-step check): system and custom search attributes, AND/OR/NOT, =, !=, <, >, BETWEEN, IN, STARTS_WITH, IS NULL, NOW() arithmetic, Text and KeywordList matching, the same parser errors; ORDER BY refused as by the SQL store. Paged newest first.",
    "CountWorkflowExecutions": "Same queries as List, plus GROUP BY ExecutionStatus.",
    "ScanWorkflowExecutions": "Same as List, as on the Go server.",
    "ListOpenWorkflowExecutions": "Start time, workflow id and type filters, translated to a query like the Go server does.",
    "ListClosedWorkflowExecutions": "Close time, workflow id, type and status filters, translated to a query like the Go server does.",
    "GetSearchAttributes": "Every search attribute of the SQL store (system, predefined and the pre-allocated custom fields).",
    "StopBatchOperation": "Terminates the job's system workflow, like the Go server; operations already made stay.",
    "DescribeBatchOperation": "Type, state, counts (heartbeated progress while running, final stats after), identity, reason, query, executions.",
    "ListBatchOperations": "The namespace's batch jobs, newest first, with paging.",
    "CreateWorkerDeployment": "Matches the Go server (370-step check): request-id idempotency, conflicts with created and poll-created deployments, the 100-per-namespace limit. Deployments are kept natively, not as `temporal-sys-worker-deployment` system workflows, so those don't show in workflow listings.",
    "CreateWorkerDeploymentVersion": "Request-id idempotency, conflicts, the 100-versions limit (the oldest deletable version makes room, as on the Go server); compute configs are refused as with the worker controller off (its default).",
    "DescribeWorkerDeployment": "Version summaries, routing config and revision, manager, last modifier, conflict token. The routing config update is always complete (propagation happens in the same change).",
    "ListWorkerDeployments": "Latest change first like the Go server's visibility listing, with routing config and latest/current/ramping version summaries; paging.",
    "DeleteWorkerDeployment": "Refused while versions remain; later updates see a completed deployment like on the Go server.",
    "SetWorkerDeploymentManager": "Self or another identity, unset, no-change answers, conflict tokens; routing changes and deletes by others are refused.",
    "UpdateWorkerDeploymentVersionMetadata": "Upserts and removals, version string or object.",
}

GROUPS = [
    ("Namespaces", r"Namespace"),
    ("Workflow tasks", r"WorkflowTask|StickyTaskQueue"),
    (
        "Activity tasks (workflow activities)",
        r"^(PollActivityTaskQueue|RecordActivityTaskHeartbeat|RespondActivityTask)",
    ),
    ("Standalone activities and activity control", r"Activit"),
    ("Queries", r"Query"),
    ("Workflow updates", r"^(UpdateWorkflowExecution|PollWorkflowExecutionUpdate)$"),
    ("Schedules", r"Schedule"),
    ("Batch operations", r"Batch"),
    ("Nexus", r"Nexus"),
    ("Worker versioning and deployments", r"Deployment|BuildId|Versioning|Reachability|WorkerVersion"),
    ("Workers and task queues", r"Worker|TaskQueue|Poll"),
    ("Workflow rules", r"WorkflowRule"),
    ("Visibility (listing and searching runs)", r"List|Count|Scan|SearchAttributes"),
    ("Server and cluster info", r"SystemInfo|ClusterInfo"),
    ("Running workflows (start, signal, cancel, history...)", r"."),
]


def group_of(name: str) -> str:
    for title, pat in GROUPS:
        if re.search(pat, name):
            return title
    return GROUPS[-1][0]


def status(name: str) -> str:
    if snake(name) not in implemented:
        return "❌ No"
    return "🟡 Partial" if name in PARTIAL else "✅ Yes"


wf = rpcs(ROOT / "proto/temporal/api/workflowservice/v1/service.proto")
op = rpcs(ROOT / "proto/temporal/api/operatorservice/v1/service.proto")
admin_path = ROOT / "proto/internal/temporal/server/api/adminservice/v1/service.proto"
admin = rpcs(admin_path) if admin_path.exists() else []

grouped: "OrderedDict[str, list[str]]" = OrderedDict((t, []) for t, _ in GROUPS)
for r in wf:
    grouped[group_of(r)].append(r)

counts = {"✅ Yes": 0, "🟡 Partial": 0, "❌ No": 0}
for r in wf:
    counts[status(r)] += 1

out = []
p = out.append
p("# Parity: Go Temporal server vs rustify-temporal\n")
p("Generated by `scripts/parity.py` from the API definitions: every operation the Go Temporal server")
p("exposes, and whether rustify-temporal has it. ✅ Yes = works as SDKs expect; 🟡 Partial = works for")
p("the common case, with the limits noted; ❌ No = answers *unimplemented*.\n")
version = {
    l.split()[0]: l.split()[1] for l in (ROOT / "proto/VERSION").read_text().splitlines() if l and not l.startswith("#")
}
p(
    f"Contract: `go.temporal.io/api {version.get('go.temporal.io/api', '?')}` (temporalio/api `{version.get('temporalio/api', '?')[:12]}`), the"
)
p("exact version the Go server pins, plus the Go server's internal protos. `scripts/sync-protos.sh --check`")
p("fails if `proto/` drifts from it. Every operation below is served with that exact request and")
p("response shape, including the ones that answer *unimplemented*.\n")
p("## Summary\n")
p("| API | Operations | ✅ Yes | 🟡 Partial | ❌ No |")
p("|---|---|---|---|---|")
p(
    f"| WorkflowService (what SDKs and the CLI use) | {len(wf)} | {counts['✅ Yes']} | {counts['🟡 Partial']} | {counts['❌ No']} |"
)
p(f"| OperatorService (search attributes, clusters, Nexus endpoints) | {len(op)} | 0 | 0 | {len(op)} |")
if admin:
    p(f"| AdminService (internal: tdbg, replication, DLQ tools) | {len(admin)} | 0 | 0 | {len(admin)} |")
p("")
p("Behaviour is checked step by step against the Go server with `scripts/namespace-parity.sh`:")
p("namespaces (38 steps), workflow tasks (`e2e/wft_parity.py`, 67 steps), workflow updates")
p("(`e2e/update_parity.py`, 101 steps), running workflows (`e2e/running_parity.py`, 137 steps:")
p("history paging, delete, update-with-start, options, pause, reset), schedules")
p("(`e2e/schedule_parity.py`, 224 steps: specs, triggers, backfills, overlap policies, pause,")
p("remaining actions, results, list), workers and task queues")
p("(`e2e/task_queue_parity.py`, 264 steps: DescribeTaskQueue, pollers, stats, config, worker registry,")
p("shutdown) and visibility (`e2e/visibility_parity.py`, 408 steps: queries, errors, custom search")
p("attributes, paging, the older list APIs) and batch operations (`e2e/batch_parity.py`, 153 steps:")
p("every operation type, validation, limits, stop, progress, listing) and worker deployments")
p("(`e2e/deployment_parity.py`, 370 steps: create, describe, list, delete, versions from polls, current and")
p("ramping versions, manager, metadata, drainage, task queue versioning info, limits), all identical. Deprecated")
p("namespaces refuse new workflows, deleted ones refuse everything but describe and list.\n")
p("Everything a worker needs to run workflows (start, workflow and activity tasks, timers, signals,")
p("queries, updates, children, continue-as-new, retries, cancel, terminate, history) is in the ✅ and 🟡 rows.\n")

p("## WorkflowService, by area\n")
for title, names in grouped.items():
    if not names:
        continue
    done = sum(1 for n in names if status(n) != "❌ No")
    p(f"### {title} ({done}/{len(names)})\n")
    p("| Operation | rustify | Notes |")
    p("|---|---|---|")
    for n in sorted(names, key=lambda x: (status(x) == "❌ No", x)):
        p(f"| `{n}` | {status(n)} | {PARTIAL.get(n, NOTES.get(n, '') if status(n) != '❌ No' else '')} |")
    p("")

p("## OperatorService\n")
p("| Operation | rustify |")
p("|---|---|")
for n in op:
    p(f"| `{n}` | ❌ No |")
p("")
if admin:
    p("## AdminService (internal)\n")
    p(
        "Used by `tdbg`, `temporal operator` admin commands and replication. Served with its exact contract; every operation answers *unimplemented* for now.\n"
    )
    p(", ".join(f"`{n}`" for n in admin))
    p("")

p("## Workflow behaviour (inside the operations above)\n")
p("| Feature | Go server | rustify | Notes |")
p("|---|---|---|---|")
for row in [
    (
        "Activities, retries with backoff, all four timeouts, heartbeats",
        "✅",
        "✅ Yes",
        "Server-side retries, `next_retry_delay`, non-retryable types.",
    ),
    ("Timers (start, cancel, fire)", "✅", "✅ Yes", ""),
    ("Signals, signal-with-start, signal external workflow", "✅", "✅ Yes", "Request-id de-duplication for signals."),
    ("Queries (with a running task, query-only tasks, reject conditions)", "✅", "✅ Yes", ""),
    ("Child workflows and parent close policies", "✅", "✅ Yes", "Terminate, request-cancel, abandon."),
    ("Cancel workflow, cancel external, cancel activity", "✅", "✅ Yes", ""),
    ("Continue-as-new and workflow retry policies", "✅", "✅ Yes", ""),
    ("Execution and run timeouts", "✅", "✅ Yes", ""),
    ("Local activities, side effects, patching (markers)", "✅", "✅ Yes", "Stored as markers like the Go server."),
    ("Sticky queues and partial history", "✅", "✅ Yes", "Falls back to the normal queue after the sticky timeout."),
    (
        "Workflow-task failure, timeout and retry",
        "✅",
        "✅ Yes",
        "Retries after the first failure are transient (written only if they complete); later attempts get longer timeouts.",
    ),
    ("Workflow id reuse and conflict policies", "✅", "✅ Yes", ""),
    (
        "Search attribute upsert and memo update",
        "✅",
        "✅ Yes",
        "Searchable once written; values checked against the namespace's aliases and types at start, like the Go server.",
    ),
    ("Start delay", "✅", "✅ Yes", ""),
    ("Cron schedules", "✅", "❌ No", "Rejected with a clear error."),
    (
        "Workflow updates",
        "✅",
        "✅ Yes",
        "Speculative tasks, rejections leave no history, limits (10 in flight, 2000 total), continue-as-new hint, update-with-start.",
    ),
    ("Nexus operations", "✅", "❌ No", ""),
    (
        "Reset workflow",
        "✅",
        "✅ Yes",
        "Rebuilt from history; signals, updates, options and child results after the reset point applied again.",
    ),
    ("Delete workflow", "✅", "✅ Yes", "Closed runs are removed right away (the Go server takes about 30 s)."),
    ("Pause/unpause workflow", "Off by default", "Off", "Answers like a Go server with pause turned off."),
    (
        "Sticky queues: schedule-to-start timeout, reset",
        "✅",
        "✅ Yes",
        "The timeout is recorded and the task moves to the normal queue.",
    ),
    (
        "Refused completions (bad commands, unseen signals, bad builds)",
        "✅",
        "✅ Yes",
        "Same causes and errors; a refused retry leaves the task running.",
    ),
    (
        "Payload and pending-work limits",
        "✅",
        "✅ Yes",
        "2 MB payloads (terminates), 2000 pending activities or children.",
    ),
    ("Continue-as-new suggestion", "✅", "✅ Yes", "At 4096 events or 4 MB of history."),
    ("Eager activities", "✅", "✅ Yes", "Handed back in the workflow task completion response."),
    ("Eager workflow start", "✅", "❌ No", "SDKs fall back to normal dispatch."),
    (
        "Worker versioning (build ids, deployments)",
        "✅",
        "🟡 Partial",
        "Worker deployments, their versions and routing config are kept and reported like the Go server; tasks aren't routed by version yet, and the older build-id APIs are missing.",
    ),
    ("Completion callbacks and links", "✅", "❌ No", ""),
]:
    p("| " + " | ".join(row) + " |")
p("")

p("## Server features (outside the API)\n")
p("| Feature | Go server | rustify | Notes |")
p("|---|---|---|---|")
for row in [
    ("Persistence", "Cassandra, MySQL, PostgreSQL, SQLite", "SQLite only", "One file; WAL mode."),
    (
        "Visibility store",
        "Elasticsearch / OpenSearch, SQL with advanced queries",
        "✅ SQLite, like the Go SQL store",
        "Same table layout and query language as the Go SQLite visibility store; records are written with the run, not asynchronously.",
    ),
    (
        "Custom search attributes",
        "✅ Registered per namespace",
        "🟡 Partial",
        "Aliases for the pre-allocated fields (Keyword01...) set with UpdateNamespace, as the Go SQL store keeps them; the OperatorService calls that wrap this are missing.",
    ),
    ("Retention clean-up of closed runs", "✅", "❌ No", "Closed runs are kept forever."),
    ("Archival (history and visibility)", "✅ File store, S3, GCS", "❌ No", ""),
    (
        "Scaling out",
        "Many nodes, sharded history, partitioned task queues, membership ring",
        "❌ One process",
        "One lock over all runs.",
    ),
    ("Multi-cluster replication and failover", "✅", "❌ No", ""),
    ("Durability across restarts", "✅", "✅ Yes", "Open runs, timers, queued tasks and retries are restored."),
    ("TLS and mTLS", "✅", "❌ No", "Plain gRPC; bind to localhost or put it behind a proxy."),
    ("Authentication and authorization (JWT, claim mappers, authorizers)", "✅", "❌ No", ""),
    ("Rate limits and quotas", "✅ Per namespace, per task queue", "❌ No", ""),
    ("Dynamic config", "✅ File or service", "❌ No", "Fixed defaults (e.g. 10 s workflow task timeout)."),
    ("Metrics (Prometheus / OpenTelemetry) and tracing", "✅", "❌ No", "Logs only (RUST_LOG)."),
    ("gRPC health service", "✅", "✅ Yes", ""),
    ("gzip compression", "✅", "✅ Yes", "zstd not enabled."),
    ("HTTP/JSON API (grpc-gateway)", "✅", "❌ No", ""),
    ("Temporal Web UI", "✅", "❌ No", "The UI needs many missing operations."),
    (
        "Temporal CLI",
        "✅",
        "🟡 Partial",
        "Workflow start/signal/query/describe/list/terminate/cancel should work; schedules, operator and admin commands don't. Not yet tested.",
    ),
    (
        "Payload and history size limits",
        "✅ Enforced, warns and terminates",
        "✅ Yes",
        "2 MB payloads; 50 MB or 51,200-event histories terminate (Go defaults).",
    ),
    (
        "Official SDK compatibility",
        "All SDKs",
        "🟡 Partial",
        "Python SDK 1.36.1 (28 scenarios) and Go SDK 1.51.0 tested; Java, TypeScript, .NET, Ruby untested.",
    ),
]:
    p("| " + " | ".join(row) + " |")
p("")
p("See `bench/RESULTS.md` for speed and resource use on the operations both servers have.")
print("\n".join(out))
