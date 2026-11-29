//! Task queues as the Go server's matching service shows them: partition names and validation,
//! poller history, backlog statistics, rate limits, per-queue configuration
//! (UpdateTaskQueueConfig) and DescribeTaskQueue in its legacy and enhanced modes.
//!
//! rustify keeps one queue per name, where the Go server splits a normal queue into 4 partitions
//! ("name", "/_sys/name/1" .. "/_sys/name/3"). The root partition is this queue; polls that land
//! on another partition are forwarded to the root on the Go server, so the root sees every poller.
//! Other partitions are described as empty.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

use prost::Message;

use super::*;

/// The Go server's `matching.numTaskqueueReadPartitions` / write partitions default.
pub const NUM_PARTITIONS: i32 = 4;
/// `matching.PollerHistoryTTL`.
const POLLER_TTL_MS: i64 = 5 * 60_000;
/// How often a queue's expired pollers are dropped.
const POLLER_PURGE_MS: i64 = 60_000;
/// `matching.TaskQueueInfoByBuildIdTTL`: how long DescribeTaskQueue keeps stats and enhanced answers.
const DESCRIBE_CACHE_MS: i64 = 5_000;
/// How long a shut-down worker's polls are refused (`shutdownWorkersCacheTTL`).
const SHUTDOWN_WORKER_TTL_MS: i64 = 30_000;
/// Per-partition dispatch rate (`matching.namespaceToPartitionDispatchRate` default).
const PARTITION_RPS: f64 = 1000.0;
/// A poller that didn't ask for a rate (`defaultTaskDispatchRPS`).
const DEFAULT_POLLER_RPS: f64 = 100_000.0;
/// The default priority key (middle of 5 levels).
pub const DEFAULT_PRIORITY_KEY: i32 = 3;
/// Window for the add/dispatch rates (the Go task tracker's 30 s window).
const RATE_WINDOW_MS: i64 = 30_000;
/// `limit.maxIDLength` in the Go server's development config.
pub const MAX_ID_LENGTH: usize = 255;
/// `limit.reachabilityQueryBuildIds`.
const REACHABILITY_BUILD_ID_LIMIT: usize = 5;
/// `matching.maxFairnessKeyWeightOverrides`.
const MAX_FAIRNESS_OVERRIDES: usize = 1000;
/// Longest rate-limit reason (`maxReasonLength`).
const MAX_REASON_LENGTH: usize = 1000;
const FAIRNESS_KEY_MAX_LENGTH: usize = 64;
const SYS_PREFIX: &str = "/_sys/";
/// Task queues of the server's own per-namespace worker have a single partition.
const PER_NS_WORKER_TQ: &str = "temporal-sys-per-ns-tq";

/// Go's short enum names (`enumspb.TaskQueueType.String()`), used in its error messages.
pub fn tq_type_name(t: i32) -> String {
    match t {
        0 => "Unspecified".into(),
        1 => "Workflow".into(),
        2 => "Activity".into(),
        3 => "Nexus".into(),
        n => n.to_string(),
    }
}

fn qkind_of(task_type: i32) -> Option<QKind> {
    match task_type {
        1 => Some(QKind::Workflow),
        2 => Some(QKind::Activity),
        _ => None,
    }
}

// ---------------- names and partitions (Go's tqid package) ----------------

/// One partition of a task queue.
#[derive(Debug, Clone)]
pub struct Partition {
    /// The task queue's name (for a sticky queue, the sticky queue's own name).
    pub base: String,
    /// 0 for the root of a normal queue.
    pub id: i32,
    pub kind: enums::TaskQueueKind,
}

impl Partition {
    pub fn is_root(&self) -> bool {
        self.kind == enums::TaskQueueKind::Normal && self.id == 0
    }
}

fn parse_rpc_name(name: &str) -> R<(String, i32)> {
    let mut base = name.to_string();
    let mut id = 0;
    if name.starts_with(SYS_PREFIX) {
        let bad = || invalid(format!("invalid task queue partition name {name}"));
        let off = name.rfind('/').filter(|&o| o > SYS_PREFIX.len()).ok_or_else(bad)?;
        base = name[SYS_PREFIX.len()..off].to_string();
        id = name[off + 1..].parse::<i32>().ok().filter(|&p| p > 0).ok_or_else(bad)?;
    }
    if base.starts_with(SYS_PREFIX) {
        return Err(invalid(format!(
            "task queue family name cannot have prefix /_sys/ {base}"
        )));
    }
    Ok((base, id))
}

/// Go's tqid.PartitionFromProto.
pub fn partition_from_proto(tq: &taskqueue::TaskQueue, task_type: i32) -> R<Partition> {
    let (base, id) = parse_rpc_name(&tq.name)?;
    let kind = enums::TaskQueueKind::try_from(tq.kind).unwrap_or(enums::TaskQueueKind::Unspecified);
    if !tq.normal_name.is_empty() && kind != enums::TaskQueueKind::Sticky {
        return Err(invalid(format!(
            "only sticky queues can have normal name. tq: {base}, normal name: {}",
            tq.normal_name
        )));
    }
    match kind {
        enums::TaskQueueKind::Sticky => {
            if id != 0 {
                // A plain error on the Go server: it reaches clients as a masked internal error.
                return Err(Status::unknown(format!(
                    "only sticky partitions can not have non-zero partition ID. base name: {base}, normal name: {}",
                    tq.normal_name
                )));
            }
            Ok(Partition { base, id: 0, kind })
        }
        enums::TaskQueueKind::WorkerCommands => {
            if id != 0 {
                return Err(invalid(format!(
                    "worker-commands partitions cannot have non-zero partition ID. base name: {base}"
                )));
            }
            if task_type != enums::TaskQueueType::Nexus as i32 {
                return Err(invalid(format!(
                    "worker-commands partitions must have nexus task type, got: {}. base name: {base}",
                    tq_type_name(task_type)
                )));
            }
            Ok(Partition { base, id: 0, kind })
        }
        _ => Ok(Partition {
            base,
            id,
            kind: enums::TaskQueueKind::Normal,
        }),
    }
}

fn validate_name(name: &str, expect_root: bool) -> R<()> {
    if name.is_empty() {
        return Err(invalid("taskQueue is not set"));
    }
    if name.len() > MAX_ID_LENGTH {
        return Err(invalid("taskQueue length exceeds limit"));
    }
    if expect_root && name.starts_with(SYS_PREFIX) {
        return Err(invalid("task queue name cannot start with reserved prefix /_sys/"));
    }
    Ok(())
}

/// Go's tqid.NormalizeAndValidate (`expect_root`) and NormalizeAndValidatePartition.
pub fn normalize_and_validate(tq: &mut Option<taskqueue::TaskQueue>, expect_root: bool) -> R<taskqueue::TaskQueue> {
    let tq = tq.as_mut().ok_or_else(|| invalid("taskQueue is not set"))?;
    if tq.kind == enums::TaskQueueKind::Unspecified as i32 {
        tq.kind = enums::TaskQueueKind::Normal as i32;
    }
    if tq.name.is_empty() {
        return Err(invalid("missing task queue name"));
    }
    validate_name(&tq.name, expect_root)?;
    if tq.kind == enums::TaskQueueKind::Sticky as i32 && !tq.normal_name.is_empty() {
        validate_name(&tq.normal_name, false)?;
    }
    Ok(tq.clone())
}

fn partition_count(name: &str) -> i32 {
    if name == PER_NS_WORKER_TQ { 1 } else { NUM_PARTITIONS }
}

fn rpc_name(base: &str, id: i32) -> String {
    if id == 0 {
        base.to_string()
    } else {
        format!("{SYS_PREFIX}{base}/{id}")
    }
}

// ---------------- per-queue bookkeeping ----------------

/// What a poller last told the server about itself.
#[derive(Clone, Default)]
pub struct PollerMeta {
    pub rate_per_second: Option<f64>,
    pub worker_version_capabilities: Option<common::WorkerVersionCapabilities>,
    pub deployment_options: Option<crate::proto::temporal::api::deployment::v1::WorkerDeploymentOptions>,
}

/// A task added to a queue whose priority isn't known yet (a run being changed is out of the run
/// map while its task is added), in the order added.
struct Incoming {
    task: TaskRef,
    at_ms: i64,
}

/// A task in a priority subqueue.
struct Queued {
    task: TaskRef,
    /// When the task became due (its schedule time, kept across restarts): the backlog age.
    due_ms: i64,
    /// Queries are handed out like tasks but aren't backlog (the Go server never stores them).
    query: bool,
}

#[derive(Default)]
struct Subqueue {
    q: VecDeque<Queued>,
    /// Due times of the entries that are tasks, not queries (the oldest gives the backlog age).
    due: BTreeMap<i64, usize>,
}

impl Subqueue {
    fn push(&mut self, item: Queued) {
        if !item.query {
            *self.due.entry(item.due_ms).or_default() += 1;
        }
        self.q.push_back(item);
    }

    fn pop(&mut self) -> Option<Queued> {
        let item = self.q.pop_front()?;
        if !item.query
            && let Some(n) = self.due.get_mut(&item.due_ms)
        {
            *n -= 1;
            if *n == 0 {
                self.due.remove(&item.due_ms);
            }
        }
        Some(item)
    }

    fn tasks(&self) -> usize {
        self.due.values().sum()
    }
}

/// Matching-side state of one queue: its tasks by priority, pollers and rates.
#[derive(Default)]
pub struct QueueInfo {
    pub pollers: HashMap<String, PollerMeta>,
    incoming: VecDeque<Incoming>,
    /// Priority key -> tasks, oldest first (the Go server's subqueues).
    subqueues: BTreeMap<i32, Subqueue>,
    /// Priority keys this queue has seen.
    priorities: BTreeSet<i32>,
    added: VecDeque<(i64, i32)>,
    dispatched: VecDeque<(i64, i32)>,
    /// The rate the last poller asked for (activity pollers' max_tasks_per_second).
    pub worker_rps: Option<f64>,
    last_poller_purge_ms: i64,
}

impl QueueInfo {
    fn trim(&mut self, now: i64) {
        while self.added.front().is_some_and(|(t, _)| *t < now - RATE_WINDOW_MS) {
            self.added.pop_front();
        }
        while self.dispatched.front().is_some_and(|(t, _)| *t < now - RATE_WINDOW_MS) {
            self.dispatched.pop_front();
        }
    }

    /// Tasks waiting, queries included (the backlog hint a poll response carries).
    pub fn len(&self) -> usize {
        self.incoming.len() + self.subqueues.values().map(|s| s.q.len()).sum::<usize>()
    }
}

fn key_of(p: &Option<common::Priority>) -> Option<i32> {
    p.as_ref().map(|p| p.priority_key).filter(|k| *k > 0)
}

// ---------------- task queue configuration ----------------

/// The configuration of a task queue family (all its types), like the Go server's task queue
/// user data: per-type config and the clock its updates are stamped with.
#[derive(Default, Clone)]
pub struct FamilyConfig {
    pub clock_ms: i64,
    pub per_type: BTreeMap<i32, taskqueue::TaskQueueConfig>,
}

// ---------------- describe cache ----------------

#[derive(Clone)]
enum Cached {
    Stats(taskqueue::TaskQueueStats, HashMap<i32, taskqueue::TaskQueueStats>),
    TypeInfo(taskqueue::TaskQueueTypeInfo),
}

/// Engine-wide task queue and worker state.
#[derive(Default)]
pub struct TqState {
    /// (namespace, task queue family) -> configuration.
    pub configs: HashMap<(String, String), FamilyConfig>,
    /// Worker instance keys that shut down recently -> when they did.
    shutdown_workers: HashMap<String, i64>,
    cache: HashMap<String, (i64, Cached)>,
    pub workers: super::workers::Registry,
}

impl TqState {
    pub fn worker_shut_down(&mut self, key: &str) -> bool {
        if key.is_empty() {
            return false;
        }
        let now = now_ms();
        self.shutdown_workers.retain(|_, t| *t + SHUTDOWN_WORKER_TTL_MS > now);
        self.shutdown_workers.contains_key(key)
    }

    /// Drop expired describe answers (once per DescribeTaskQueue).
    fn cache_purge(&mut self) {
        let now = now_ms();
        self.cache.retain(|_, (t, _)| *t + DESCRIBE_CACHE_MS > now);
    }

    fn cache_get(&self, key: &str) -> Option<Cached> {
        let now = now_ms();
        self.cache
            .get(key)
            .filter(|(t, _)| *t + DESCRIBE_CACHE_MS > now)
            .map(|(_, v)| v.clone())
    }

    fn cache_put(&mut self, key: String, v: Cached) {
        self.cache.insert(key, (now_ms(), v));
    }

    fn api_rps(&self, ns: &str, name: &str, task_type: i32) -> Option<f32> {
        self.configs
            .get(&(ns.to_string(), name.to_string()))?
            .per_type
            .get(&task_type)?
            .queue_rate_limit
            .as_ref()?
            .rate_limit
            .as_ref()
            .map(|r| r.requests_per_second)
    }
}

/// The rate limit a partition dispatches at, and where it comes from (Go's rateLimitManager):
/// the API-set rate, else the last poller's, capped by the system rate; reported for the whole
/// queue (per-partition rate times the partition count).
fn effective_rate(api: Option<f32>, worker: Option<f64>) -> (f32, enums::RateLimitSource) {
    use enums::RateLimitSource as S;
    let parts = NUM_PARTITIONS as f64;
    let (rps, src) = match (api, worker) {
        (Some(a), _) => (a as f64 / parts, S::Api),
        (None, Some(w)) => (w / parts, S::Worker),
        _ => (f64::INFINITY, S::Unspecified),
    };
    if rps < PARTITION_RPS {
        ((rps * parts) as f32, src)
    } else {
        ((PARTITION_RPS * parts) as f32, S::System)
    }
}

fn zero_stats() -> taskqueue::TaskQueueStats {
    taskqueue::TaskQueueStats {
        approximate_backlog_age: Some(dur_from_ms(0)),
        ..Default::default()
    }
}

fn merge_stats(into: &mut taskqueue::TaskQueueStats, from: &taskqueue::TaskQueueStats) {
    into.approximate_backlog_count += from.approximate_backlog_count;
    let a = dur_ms(&into.approximate_backlog_age);
    let b = dur_ms(&from.approximate_backlog_age);
    into.approximate_backlog_age = if a >= b {
        into.approximate_backlog_age.or(Some(dur_from_ms(0)))
    } else {
        from.approximate_backlog_age
    };
    into.tasks_add_rate += from.tasks_add_rate;
    into.tasks_dispatch_rate += from.tasks_dispatch_rate;
    into.rate_limiting_active |= from.rate_limiting_active;
}

/// Go's zero time (0001-01-01T00:00:00Z), which the unversioned versioning info carries.
fn go_zero_time() -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: -62_135_596_800,
        nanos: 0,
    }
}

impl Inner {
    // ---------------- queue bookkeeping (called by the engine) ----------------

    /// Add a task to a queue (from `enqueue`). Its priority is looked up on the next poll or
    /// describe, once the change that added it is done.
    pub(crate) fn note_enqueued(&mut self, ns: &str, name: &str, kind: QKind, task: TaskRef) {
        let q = self.queue(ns, name, kind);
        q.info.incoming.push_back(Incoming { task, at_ms: now_ms() });
    }

    /// Put the queue's new tasks in their priority subqueues: each task's priority and due time
    /// are looked up once. Tasks pushed straight onto `Queue::tasks` count as new too.
    fn settle(&mut self, ns: &str, name: &str, kind: QKind) {
        let key = (ns.to_string(), name.to_string(), kind);
        let Some(q) = self.queues.get_mut(&key) else { return };
        let now = now_ms();
        let mut incoming = std::mem::take(&mut q.info.incoming);
        incoming.extend(q.tasks.drain(..).map(|task| Incoming { task, at_ms: now }));
        if incoming.is_empty() {
            return;
        }
        let placed: Vec<(i32, Queued, i64)> = incoming
            .into_iter()
            .map(|i| {
                let (pri, due) = self.task_meta(ns, &i.task, kind);
                let query = matches!(i.task, TaskRef::Query { .. });
                let due_ms = due.filter(|d| *d > 0).map_or(i.at_ms, |d| d.min(i.at_ms));
                (
                    pri,
                    Queued {
                        task: i.task,
                        due_ms,
                        query,
                    },
                    i.at_ms,
                )
            })
            .collect();
        let q = self.queues.get_mut(&key).expect("present");
        for (pri, item, at) in placed {
            q.info.priorities.insert(pri);
            q.info.added.push_back((at, pri));
            q.info.subqueues.entry(pri).or_default().push(item);
        }
        q.info.trim(now);
    }

    /// Take the next task of a queue: the oldest of the highest priority (lowest key), as the
    /// Go server's priority matcher does. Counted as dispatched.
    pub(crate) fn pop_task(&mut self, ns: &str, name: &str, kind: QKind) -> Option<TaskRef> {
        self.settle(ns, name, kind);
        let q = self.queues.get_mut(&(ns.to_string(), name.to_string(), kind))?;
        let mut entry = q.info.subqueues.first_entry()?;
        let pri = *entry.key();
        let sq = entry.get_mut();
        let item = sq.pop()?;
        if sq.q.is_empty() {
            entry.remove();
        }
        let now = now_ms();
        q.info.dispatched.push_back((now, pri));
        q.info.trim(now);
        Some(item.task)
    }

    /// How many tasks wait in a queue (queries included).
    pub(crate) fn backlog_len(&mut self, ns: &str, name: &str, kind: QKind) -> usize {
        let q = self.queue(ns, name, kind);
        q.tasks.len() + q.info.len()
    }

    /// A task's priority key (the activity's own, else its run's) and when it became due (the
    /// stored schedule time, which survives restarts).
    fn task_meta(&self, ns: &str, t: &TaskRef, kind: QKind) -> (i32, Option<i64>) {
        let (run_id, sid) = match t {
            TaskRef::Wft { run_id, scheduled_id } => (run_id.clone(), *scheduled_id),
            TaskRef::Activity {
                run_id, scheduled_id, ..
            } => (run_id.clone(), *scheduled_id),
            TaskRef::Query { query_id } => match self.queries.get(query_id) {
                Some(q) => (q.key.1.clone(), 0),
                None => return (DEFAULT_PRIORITY_KEY, None),
            },
        };
        let Some(ex) = self.execs.get(&(ns.to_string(), run_id)) else {
            return (DEFAULT_PRIORITY_KEY, None);
        };
        let run_pri = key_of(&ex.s.priority).unwrap_or(DEFAULT_PRIORITY_KEY);
        match t {
            TaskRef::Activity { .. } if kind == QKind::Activity => {
                let a = ex.s.activities.get(&sid);
                let pri = a
                    .and_then(|a| a.attrs.as_ref())
                    .and_then(|a| key_of(&a.priority))
                    .unwrap_or(run_pri);
                let due = a.map(|a| {
                    if a.attempt_scheduled_ms > 0 {
                        a.attempt_scheduled_ms
                    } else {
                        a.scheduled_ms
                    }
                });
                (pri, due)
            }
            TaskRef::Wft { scheduled_id, .. } => {
                let due =
                    ex.s.wft
                        .as_ref()
                        .filter(|w| w.scheduled_id == *scheduled_id)
                        .map(|w| w.scheduled_ms);
                (run_pri, due)
            }
            _ => (run_pri, None),
        }
    }

    /// Record a poll (when it starts and when it ends): the poller's identity, the rate it asked
    /// for and, for activity queues, the worker-set dispatch rate.
    pub(crate) fn note_poll(&mut self, ns: &str, name: &str, kind: QKind, identity: &str, meta: PollerMeta) {
        let q = self.queue(ns, name, kind);
        q.info.worker_rps = meta.rate_per_second;
        let now = now_ms();
        // Go's poller history is a TTL cache: forget pollers not seen for 5 minutes.
        if now - q.info.last_poller_purge_ms >= POLLER_PURGE_MS {
            q.info.last_poller_purge_ms = now;
            let cutoff = now - POLLER_TTL_MS;
            q.pollers.retain(|_, t| *t > cutoff);
            let Queue { pollers, info, .. } = q;
            info.pollers.retain(|id, _| pollers.contains_key(id));
        }
        if identity.is_empty() {
            return;
        }
        q.pollers.insert(identity.to_string(), now);
        q.info.pollers.insert(identity.to_string(), meta);
    }

    /// A poll returned: its poller counts as seen now, unless its worker was shut down (Go skips
    /// the update for cancelled polls).
    pub fn poll_ended(&mut self, ns: &str, name: &str, kind: QKind, identity: &str, key: &str, meta: PollerMeta) {
        if !self.tq.worker_shut_down(key) {
            self.note_poll(ns, name, kind, identity, meta);
        }
    }

    /// The namespace check the Go frontend makes for the task queue and worker operations.
    pub fn check_matching_ns(&self, ns: &str) -> R<()> {
        if ns.is_empty() {
            return Err(invalid("Namespace is empty."));
        }
        self.check_ns(ns, super::namespace::ALLOW_DEFAULT)
    }

    fn poller_infos(&self, ns: &str, name: &str, kind: QKind) -> Vec<taskqueue::PollerInfo> {
        let Some(q) = self.queues.get(&(ns.to_string(), name.to_string(), kind)) else {
            return vec![];
        };
        let cutoff = now_ms() - POLLER_TTL_MS;
        let mut out: Vec<_> = q
            .pollers
            .iter()
            .filter(|(_, t)| **t > cutoff)
            .map(|(id, t)| {
                let m = q.info.pollers.get(id).cloned().unwrap_or_default();
                taskqueue::PollerInfo {
                    identity: id.clone(),
                    last_access_time: Some(ts_from_ms(*t)),
                    rate_per_second: m.rate_per_second.unwrap_or(DEFAULT_POLLER_RPS),
                    worker_version_capabilities: m.worker_version_capabilities,
                    deployment_options: m.deployment_options,
                }
            })
            .collect();
        out.sort_by(|a, b| a.identity.cmp(&b.identity));
        out
    }

    /// Stats per priority key of one queue (Go's GetStatsByPriority, rates included).
    fn stats_by_priority(
        &mut self,
        ns: &str,
        name: &str,
        kind: Option<QKind>,
    ) -> HashMap<i32, taskqueue::TaskQueueStats> {
        let mut out: HashMap<i32, taskqueue::TaskQueueStats> = HashMap::new();
        out.insert(DEFAULT_PRIORITY_KEY, zero_stats());
        let Some(kind) = kind else { return out };
        self.settle(ns, name, kind);
        let Some(q) = self.queues.get(&(ns.to_string(), name.to_string(), kind)) else {
            return out;
        };
        let now = now_ms();
        for p in &q.info.priorities {
            out.entry(*p).or_insert_with(zero_stats);
        }
        for (pri, sq) in &q.info.subqueues {
            let s = out.entry(*pri).or_insert_with(zero_stats);
            s.approximate_backlog_count = sq.tasks() as i64;
            if let Some((oldest, _)) = sq.due.first_key_value() {
                s.approximate_backlog_age = Some(dur_from_ms((now - oldest).max(0)));
            }
        }
        // Queries count in the rates (as on the Go server), not in the backlog.
        let secs = RATE_WINDOW_MS as f32 / 1000.0;
        for (t, pri) in &q.info.added {
            if *t >= now - RATE_WINDOW_MS {
                out.entry(*pri).or_insert_with(zero_stats).tasks_add_rate += 1.0 / secs;
            }
        }
        for (t, pri) in &q.info.dispatched {
            if *t >= now - RATE_WINDOW_MS {
                out.entry(*pri).or_insert_with(zero_stats).tasks_dispatch_rate += 1.0 / secs;
            }
        }
        out
    }

    fn backlog_count(&mut self, ns: &str, name: &str, kind: Option<QKind>) -> i64 {
        let Some(kind) = kind else { return 0 };
        self.settle(ns, name, kind);
        self.queues
            .get(&(ns.to_string(), name.to_string(), kind))
            .map(|q| q.info.subqueues.values().map(|s| s.tasks()).sum::<usize>() as i64)
            .unwrap_or(0)
    }

    fn rate_of(&self, ns: &str, p: &Partition, task_type: i32) -> (f32, enums::RateLimitSource) {
        let api = if p.kind == enums::TaskQueueKind::Normal {
            self.tq.api_rps(ns, &p.base, task_type)
        } else {
            None
        };
        // The worker-set rate comes with polls, which reach the root (see the module docs).
        let worker = qkind_of(task_type)
            .filter(|_| p.id == 0)
            .and_then(|k| self.queues.get(&(ns.to_string(), p.base.clone(), k)))
            .and_then(|q| q.info.worker_rps);
        effective_rate(api, worker)
    }

    // ---------------- DescribeTaskQueue ----------------

    pub fn describe_task_queue(&mut self, mut r: wsv1::DescribeTaskQueueRequest) -> R<wsv1::DescribeTaskQueueResponse> {
        use enums::DescribeTaskQueueMode as Mode;
        let ns = r.namespace.clone();
        self.ns_id(&ns)?;
        self.tq.cache_purge();
        let enhanced = r.api_mode == Mode::Enhanced as i32;
        let tq = normalize_and_validate(&mut r.task_queue, enhanced)?;
        if r.task_queue_type == 0 || enhanced {
            r.task_queue_type = enums::TaskQueueType::Workflow as i32;
        }
        if r.task_queue_types.is_empty() {
            r.task_queue_types = vec![
                enums::TaskQueueType::Workflow as i32,
                enums::TaskQueueType::Activity as i32,
            ];
        }
        if r.report_task_reachability
            && r.versions.as_ref().map(|v| v.build_ids.len()).unwrap_or(0) > REACHABILITY_BUILD_ID_LIMIT
        {
            return Err(invalid(format!(
                "Too many build ids queried at once with ReportTaskReachability==true, limit: {REACHABILITY_BUILD_ID_LIMIT}"
            )));
        }
        if enhanced {
            if tq.kind == enums::TaskQueueKind::Sticky as i32 {
                return Err(invalid(
                    "Enhanced DescribeTaskQueue is not valid for a sticky queue, use api_mode=UNSPECIFIED or a normal queue.",
                ));
            }
            match partition_from_proto(&tq, r.task_queue_type) {
                Err(_) => {
                    return Err(invalid(
                        "Task Queue Partition invalid, use a different Task Queue or Task Queue Type",
                    ));
                }
                Ok(p) if !p.is_root() => {
                    return Err(invalid(
                        "Enhanced DescribeTaskQueue is not valid for non-root queue partitions, use api_mode=UNSPECIFIED or a normal queue root name.",
                    ));
                }
                Ok(p) => return Ok(self.describe_enhanced(&ns, &p, &r)),
            }
        }
        let p = partition_from_proto(&tq, r.task_queue_type)?;
        self.describe_legacy(&ns, &p, &r)
    }

    fn describe_legacy(
        &mut self,
        ns: &str,
        p: &Partition,
        r: &wsv1::DescribeTaskQueueRequest,
    ) -> R<wsv1::DescribeTaskQueueResponse> {
        let tt = r.task_queue_type;
        let kind = qkind_of(tt);
        // Only the partition a poll landed on (and the root it was forwarded to) knows the poller.
        let local = p.id == 0;
        let mut resp = wsv1::DescribeTaskQueueResponse {
            pollers: match kind {
                Some(k) if local => self.poller_infos(ns, &p.base, k),
                _ => vec![],
            },
            ..Default::default()
        };
        let (rps, src) = self.rate_of(ns, p, tt);
        #[allow(deprecated)]
        if r.include_task_queue_status {
            resp.task_queue_status = Some(taskqueue::TaskQueueStatus {
                backlog_count_hint: if local {
                    self.backlog_count(ns, &p.base, kind)
                } else {
                    0
                },
                read_level: 0,
                ack_level: 0,
                rate_per_second: rps as f64,
                task_id_block: Some(taskqueue::TaskIdBlock {
                    start_id: 1,
                    end_id: 100_000,
                }),
            });
        }
        if p.kind == enums::TaskQueueKind::Normal {
            #[allow(deprecated)]
            let info = taskqueue::TaskQueueVersioningInfo {
                current_version: "__unversioned__".into(),
                update_time: Some(go_zero_time()),
                ..Default::default()
            };
            resp.versioning_info = Some(info);
        }
        if r.report_stats {
            if !p.is_root() {
                return Err(invalid(
                    "DescribeTaskQueue stats are only supported for the root partition",
                ));
            }
            let key = format!("dtq_default\0{ns}\0{}\0{tt}", p.base);
            let (stats, by_pri) = match self.tq.cache_get(&key) {
                Some(Cached::Stats(s, b)) => (s, b),
                _ => {
                    let by_pri = self.stats_by_priority(ns, &p.base, kind);
                    let mut total = taskqueue::TaskQueueStats::default();
                    for s in by_pri.values() {
                        merge_stats(&mut total, s);
                    }
                    self.tq.cache_put(key, Cached::Stats(total, by_pri.clone()));
                    (total, by_pri)
                }
            };
            resp.stats = Some(stats);
            resp.stats_by_priority_key = by_pri;
        }
        if r.report_config {
            resp.config = self
                .tq
                .configs
                .get(&(ns.to_string(), p.base.clone()))
                .and_then(|c| c.per_type.get(&tt).cloned());
        }
        resp.effective_rate_limit = Some(wsv1::describe_task_queue_response::EffectiveRateLimit {
            requests_per_second: rps,
            rate_limit_source: src as i32,
        });
        Ok(resp)
    }

    /// The deprecated enhanced mode: pollers and stats per build id and task queue type, from a
    /// cache refreshed at most every 5 seconds (as on the Go server).
    #[allow(deprecated)]
    fn describe_enhanced(
        &mut self,
        ns: &str,
        p: &Partition,
        r: &wsv1::DescribeTaskQueueRequest,
    ) -> wsv1::DescribeTaskQueueResponse {
        let mut build_ids: BTreeSet<String> = BTreeSet::new();
        match &r.versions {
            None => {
                build_ids.insert(String::new());
            }
            Some(v) => {
                build_ids.extend(v.build_ids.iter().cloned());
                if v.unversioned {
                    build_ids.insert(String::new());
                }
            }
        }
        let cache_key = |bid: &str, t: i32| format!("dtq_enhanced\0{ns}\0{}\0{bid}\0{t}", p.base);
        let mut infos: HashMap<String, HashMap<i32, taskqueue::TaskQueueTypeInfo>> = HashMap::new();
        let mut missing = false;
        'outer: for bid in &build_ids {
            for t in &r.task_queue_types {
                match self.tq.cache_get(&cache_key(bid, *t)) {
                    Some(Cached::TypeInfo(i)) => {
                        infos.entry(bid.clone()).or_default().insert(*t, i);
                    }
                    _ => {
                        missing = true;
                        break 'outer;
                    }
                }
            }
        }
        if missing {
            infos.clear();
            for bid in &build_ids {
                for t in &r.task_queue_types {
                    let kind = qkind_of(*t).filter(|_| bid.is_empty());
                    let mut info = taskqueue::TaskQueueTypeInfo::default();
                    if r.report_pollers {
                        info.pollers = kind.map(|k| self.poller_infos(ns, &p.base, k)).unwrap_or_default();
                    }
                    if r.report_stats {
                        let mut total = taskqueue::TaskQueueStats::default();
                        for s in self.stats_by_priority(ns, &p.base, kind).values() {
                            merge_stats(&mut total, s);
                        }
                        info.stats = Some(total);
                    }
                    self.tq.cache_put(cache_key(bid, *t), Cached::TypeInfo(info.clone()));
                    infos.entry(bid.clone()).or_default().insert(*t, info);
                }
            }
        }
        let versions_info = infos
            .into_iter()
            .map(|(bid, types_info)| {
                // Without worker versioning rules the unversioned queue gets every task and no
                // build id gets any (the Go server's reachability answer for that case).
                let task_reachability = match (r.report_task_reachability, bid.is_empty()) {
                    (false, _) => enums::BuildIdTaskReachability::Unspecified,
                    (true, true) => enums::BuildIdTaskReachability::Reachable,
                    (true, false) => enums::BuildIdTaskReachability::Unreachable,
                } as i32;
                (
                    bid,
                    taskqueue::TaskQueueVersionInfo {
                        types_info,
                        task_reachability,
                    },
                )
            })
            .collect();
        wsv1::DescribeTaskQueueResponse {
            versions_info,
            ..Default::default()
        }
    }

    // ---------------- ListTaskQueuePartitions ----------------

    pub fn list_task_queue_partitions(
        &mut self,
        mut r: wsv1::ListTaskQueuePartitionsRequest,
        host: &str,
    ) -> R<wsv1::ListTaskQueuePartitionsResponse> {
        let tq = normalize_and_validate(&mut r.task_queue, true)?;
        self.ns_id(&r.namespace)?;
        let parts: Vec<taskqueue::TaskQueuePartitionMetadata> = (0..partition_count(&tq.name))
            .map(|i| taskqueue::TaskQueuePartitionMetadata {
                key: rpc_name(&tq.name, i),
                owner_host_name: host.to_string(),
            })
            .collect();
        Ok(wsv1::ListTaskQueuePartitionsResponse {
            activity_task_queue_partitions: parts.clone(),
            workflow_task_queue_partitions: parts,
        })
    }

    // ---------------- UpdateTaskQueueConfig ----------------

    pub fn update_task_queue_config(
        &mut self,
        r: wsv1::UpdateTaskQueueConfigRequest,
    ) -> R<wsv1::UpdateTaskQueueConfigResponse> {
        use wsv1::update_task_queue_config_request::RateLimitUpdate;
        self.ns_id(&r.namespace)?;
        let workflow = r.task_queue_type == enums::TaskQueueType::Workflow as i32;
        let check = |u: &Option<RateLimitUpdate>, label: &str, what: &str| -> R<()> {
            let Some(u) = u else { return Ok(()) };
            let Some(rl) = &u.rate_limit else { return Ok(()) };
            if workflow {
                return Err(invalid(format!(
                    "Setting {what} on workflow task queues is not allowed."
                )));
            }
            if rl.requests_per_second < 0.0 {
                return Err(invalid(format!(
                    "RequestsPerSecond for {label} rate limit must be non-negative."
                )));
            }
            if u.reason.len() > MAX_REASON_LENGTH {
                return Err(invalid(format!(
                    "{label}.Reason field too long (max {MAX_REASON_LENGTH} characters)."
                )));
            }
            Ok(())
        };
        check(&r.update_queue_rate_limit, "UpdateQueueRateLimit", "rate limit")?;
        check(
            &r.update_fairness_key_rate_limit_default,
            "UpdateFairnessKeyRateLimitDefault",
            "fairness key rate limit",
        )?;
        if r.identity.len() > MAX_ID_LENGTH {
            return Err(invalid(format!(
                "Identity field too long (max {MAX_ID_LENGTH} characters)."
            )));
        }
        validate_fairness_update(&r.set_fairness_weight_overrides, &r.unset_fairness_weight_overrides)?;
        if r.task_queue.starts_with(SYS_PREFIX) {
            return Err(invalid(format!(
                "task queue family name cannot have prefix /_sys/ {}",
                r.task_queue
            )));
        }

        let fkey = (r.namespace.clone(), r.task_queue.clone());
        let mut fam = self.tq.configs.get(&fkey).cloned().unwrap_or_default();
        let now = now_ms().max(fam.clock_ms);
        let cfg = fam.per_type.entry(r.task_queue_type).or_default();
        let build = |u: &RateLimitUpdate| taskqueue::RateLimitConfig {
            rate_limit: u.rate_limit.as_ref().map(|x| taskqueue::RateLimit {
                requests_per_second: x.requests_per_second,
            }),
            metadata: Some(taskqueue::ConfigMetadata {
                reason: u.reason.clone(),
                update_identity: r.identity.clone(),
                update_time: Some(ts_from_ms(now)),
            }),
        };
        if let Some(u) = &r.update_queue_rate_limit {
            cfg.queue_rate_limit = Some(build(u));
        }
        if let Some(u) = &r.update_fairness_key_rate_limit_default {
            cfg.fairness_keys_rate_limit_default = Some(build(u));
        }
        if !r.set_fairness_weight_overrides.is_empty() || !r.unset_fairness_weight_overrides.is_empty() {
            if cfg.fairness_weight_overrides.is_empty() {
                cfg.fairness_weight_overrides = r.set_fairness_weight_overrides.clone();
            } else {
                let mut m = cfg.fairness_weight_overrides.clone();
                for k in &r.unset_fairness_weight_overrides {
                    m.remove(k);
                }
                m.extend(r.set_fairness_weight_overrides.clone());
                if m.len() > MAX_FAIRNESS_OVERRIDES {
                    return Err(invalid(
                        "fairness weight overrides update rejected: exceeding maximum key size",
                    ));
                }
                cfg.fairness_weight_overrides = m;
            }
        }
        let cfg = cfg.clone();
        fam.clock_ms = now;
        self.store
            .save_task_queue_config(
                &r.namespace,
                &r.task_queue,
                r.task_queue_type,
                now,
                &cfg.encode_to_vec(),
            )
            .map_err(internal)?;
        self.tq.configs.insert(fkey, fam);
        Ok(wsv1::UpdateTaskQueueConfigResponse { config: Some(cfg) })
    }

    /// Load task queue configuration after a restart.
    pub(crate) fn load_task_queue_configs(&mut self) -> anyhow::Result<()> {
        for (ns, tq, tt, clock, data) in self.store.load_task_queue_configs()? {
            let cfg = taskqueue::TaskQueueConfig::decode(data.as_slice())?;
            let fam = self.tq.configs.entry((ns, tq)).or_default();
            fam.clock_ms = fam.clock_ms.max(clock);
            fam.per_type.insert(tt, cfg);
        }
        Ok(())
    }

    // ---------------- ShutdownWorker ----------------

    /// Go's ShutdownWorker matching side: the worker's outstanding polls end (and its polls are
    /// refused for 30 s), it leaves the poller history of its task queue, and its sticky queue
    /// is unloaded (forgetting the sticky pollers).
    pub fn shutdown_worker_polls(&mut self, r: &wsv1::ShutdownWorkerRequest) {
        if !r.worker_instance_key.is_empty() && !r.task_queue.is_empty() && !r.task_queue.starts_with(SYS_PREFIX) {
            self.tq.shutdown_workers.insert(r.worker_instance_key.clone(), now_ms());
            let mut kinds = vec![];
            if r.task_queue_types.is_empty() {
                kinds = vec![QKind::Workflow, QKind::Activity];
            } else {
                kinds.extend(r.task_queue_types.iter().filter_map(|t| qkind_of(*t)));
            }
            for k in kinds {
                if let Some(q) = self.queues.get_mut(&(r.namespace.clone(), r.task_queue.clone(), k))
                    && !r.identity.is_empty()
                {
                    q.pollers.remove(&r.identity);
                    q.info.pollers.remove(&r.identity);
                }
            }
            // Wake every poll in the namespace: the shut-down worker's polls return empty.
            for ((ns, _, _), q) in self.queues.iter() {
                if *ns == r.namespace {
                    q.notify.notify_waiters();
                }
            }
        }
        if let Some(q) = self
            .queues
            .get_mut(&(r.namespace.clone(), r.sticky_task_queue.clone(), QKind::Workflow))
        {
            q.pollers.clear();
            q.info.pollers.clear();
            q.info.worker_rps = None;
        }
    }
}

fn validate_fairness_update(set: &HashMap<String, f32>, unset: &[String]) -> R<()> {
    let total = set.len() + unset.len();
    if total > MAX_FAIRNESS_OVERRIDES {
        return Err(invalid(format!(
            "too many fairness weight overrides in request: got {total}, maximum {MAX_FAIRNESS_OVERRIDES}"
        )));
    }
    let empty = || invalid("fairness weight override key must not be empty");
    for (k, w) in set {
        if k.is_empty() {
            return Err(empty());
        }
        if k.len() > FAIRNESS_KEY_MAX_LENGTH {
            return Err(invalid("fairness key length exceeds limit"));
        }
        if *w <= 0.0 {
            return Err(invalid(format!(
                "invalid fairness weight weight for key {k:?}: must be greater than zero"
            )));
        }
    }
    for k in unset {
        if k.is_empty() {
            return Err(empty());
        }
        if k.len() > FAIRNESS_KEY_MAX_LENGTH {
            return Err(invalid("fairness key length exceeds limit"));
        }
    }
    for k in unset {
        if set.contains_key(k) {
            return Err(invalid(format!(
                "fairness weight override key {k:?} present in both set and unset lists"
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tq(name: &str, kind: i32) -> taskqueue::TaskQueue {
        taskqueue::TaskQueue {
            name: name.into(),
            kind,
            normal_name: String::new(),
        }
    }

    #[test]
    fn partitions() {
        let p = partition_from_proto(&tq("/_sys/a/2", 1), 1).unwrap();
        assert_eq!((p.base.as_str(), p.id, p.is_root()), ("a", 2, false));
        assert!(partition_from_proto(&tq("a", 1), 1).unwrap().is_root());
        assert_eq!(
            partition_from_proto(&tq("/_sys/a/x", 1), 1).unwrap_err().message(),
            "invalid task queue partition name /_sys/a/x"
        );
        assert_eq!(
            partition_from_proto(&tq("/_sys/a/0", 1), 1).unwrap_err().message(),
            "invalid task queue partition name /_sys/a/0"
        );
        assert_eq!(
            partition_from_proto(&tq("/_sys//_sys/b/1", 1), 1)
                .unwrap_err()
                .message(),
            "task queue family name cannot have prefix /_sys/ /_sys/b"
        );
        assert_eq!(rpc_name("a", 3), "/_sys/a/3");
    }

    #[test]
    fn config_survives_restart() {
        let dir = std::env::temp_dir().join(format!("rustify-tqcfg-{}", uuid::Uuid::new_v4()));
        let path = dir.to_string_lossy().to_string();
        let update = wsv1::UpdateTaskQueueConfigRequest {
            namespace: "default".into(),
            task_queue: "q".into(),
            task_queue_type: 2,
            identity: "me".into(),
            update_queue_rate_limit: Some(wsv1::update_task_queue_config_request::RateLimitUpdate {
                rate_limit: Some(taskqueue::RateLimit {
                    requests_per_second: 12.0,
                }),
                reason: "why".into(),
            }),
            set_fairness_weight_overrides: [("k".to_string(), 2.0)].into(),
            ..Default::default()
        };
        let describe = |e: &Engine| {
            e.op(|i| {
                i.describe_task_queue(wsv1::DescribeTaskQueueRequest {
                    namespace: "default".into(),
                    task_queue: Some(tq("q", 0)),
                    task_queue_type: 2,
                    report_config: true,
                    ..Default::default()
                })
            })
            .unwrap()
        };
        let before = {
            let e = Engine::open(Store::open(&path).unwrap()).unwrap();
            let set = e.op(|i| i.update_task_queue_config(update.clone())).unwrap().config;
            let d = describe(&e);
            assert_eq!(d.config, set);
            d
        };
        let e = Engine::open(Store::open(&path).unwrap()).unwrap();
        let after = describe(&e);
        assert_eq!(after.config, before.config);
        let rate = after.effective_rate_limit.unwrap();
        assert_eq!(
            (rate.requests_per_second, rate.rate_limit_source),
            (12.0, enums::RateLimitSource::Api as i32)
        );
        // Later updates are stamped no earlier than the restored clock.
        let t0 = before
            .config
            .unwrap()
            .queue_rate_limit
            .unwrap()
            .metadata
            .unwrap()
            .update_time;
        let again = e
            .op(|i| i.update_task_queue_config(update.clone()))
            .unwrap()
            .config
            .unwrap();
        let t1 = again.queue_rate_limit.unwrap().metadata.unwrap().update_time;
        assert!(t1.map(|t| (t.seconds, t.nanos)) >= t0.map(|t| (t.seconds, t.nanos)));
        drop(e);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{path}{suffix}"));
        }
    }

    fn start(e: &Engine, wid: &str, queue: &str, priority_key: i32) {
        e.op(|i| {
            i.start_workflow(wsv1::StartWorkflowExecutionRequest {
                namespace: "default".into(),
                workflow_id: wid.into(),
                workflow_type: Some(common::WorkflowType { name: "W".into() }),
                task_queue: Some(tq(queue, 1)),
                request_id: wid.into(),
                priority: (priority_key > 0).then(|| common::Priority {
                    priority_key,
                    ..Default::default()
                }),
                ..Default::default()
            })
        })
        .unwrap();
    }

    fn temp_db() -> String {
        std::env::temp_dir()
            .join(format!("rustify-tq-{}", uuid::Uuid::new_v4()))
            .to_string_lossy()
            .to_string()
    }

    fn stats(e: &Engine, name: &str) -> wsv1::DescribeTaskQueueResponse {
        e.op(|i| {
            i.describe_task_queue(wsv1::DescribeTaskQueueRequest {
                namespace: "default".into(),
                task_queue: Some(tq(name, 0)),
                report_stats: true,
                ..Default::default()
            })
        })
        .unwrap()
    }

    #[test]
    fn priority_order_and_stats() {
        let e = Engine::open(Store::open(":memory:").unwrap()).unwrap();
        start(&e, "p3a", "pq", 0);
        start(&e, "p1", "pq", 1);
        start(&e, "p3b", "pq", 0);
        start(&e, "p5", "pq", 5);
        let d = stats(&e, "pq");
        let count = |k: i32| d.stats_by_priority_key[&k].approximate_backlog_count;
        assert_eq!((count(1), count(3), count(5)), (1, 2, 1));
        assert_eq!(d.stats.unwrap().approximate_backlog_count, 4);
        let order: Vec<String> = (0..4)
            .map(|_| {
                let r = e.op(|i| i.take_wft("default", "pq", "w")).unwrap().unwrap();
                r.workflow_execution.unwrap().workflow_id
            })
            .collect();
        assert_eq!(order, ["p1", "p3a", "p3b", "p5"]);
        assert_eq!(e.lock().backlog_len("default", "pq", QKind::Workflow), 0);
    }

    #[test]
    fn large_backlog_drains_in_linear_time() {
        let e = Engine::open(Store::open(":memory:").unwrap()).unwrap();
        let n = 200_000;
        let mut g = e.lock();
        for i in 0..n {
            g.enqueue(
                "default",
                "big",
                QKind::Workflow,
                TaskRef::Wft {
                    run_id: format!("r{i}"),
                    scheduled_id: 2,
                },
            );
        }
        let t0 = std::time::Instant::now();
        let mut popped = 0;
        while let Some(t) = g.pop_task("default", "big", QKind::Workflow) {
            if popped == 0 {
                assert!(
                    matches!(t, TaskRef::Wft { ref run_id, .. } if run_id == "r0"),
                    "FIFO within a priority"
                );
            }
            popped += 1;
        }
        assert_eq!(popped, n);
        // Quadratic work would take minutes here.
        assert!(t0.elapsed() < std::time::Duration::from_secs(10), "{:?}", t0.elapsed());
    }

    #[test]
    fn backlog_age_survives_restart() {
        let path = temp_db();
        {
            let e = Engine::open(Store::open(&path).unwrap()).unwrap();
            start(&e, "aged", "ageq", 0);
            // Pretend the task has waited an hour.
            let mut g = e.lock();
            let key = g.resolve("default", "aged", "").unwrap();
            g.execs.get_mut(&key).unwrap().s.wft.as_mut().unwrap().scheduled_ms -= 3_600_000;
            g.dirty.insert(key);
            g.commit().unwrap();
        }
        let e = Engine::open(Store::open(&path).unwrap()).unwrap();
        let age = dur_ms(&stats(&e, "ageq").stats.unwrap().approximate_backlog_age);
        assert!(age >= 3_599_000, "backlog age after restart: {age} ms");
        drop(e);
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{path}{suffix}"));
        }
    }

    #[test]
    fn rates() {
        use enums::RateLimitSource as S;
        assert_eq!(effective_rate(None, None), (4000.0, S::System));
        assert_eq!(effective_rate(Some(10.0), Some(3.0)), (10.0, S::Api));
        assert_eq!(effective_rate(None, Some(7.5)), (7.5, S::Worker));
        assert_eq!(effective_rate(Some(4000.0), None), (4000.0, S::System));
        assert_eq!(effective_rate(Some(0.0), None), (0.0, S::Api));
    }
}
