//! Worker deployments (worker versioning, the current generation): deployments, their versions,
//! routing (current and ramping version, revision numbers), the manager identity, conflict
//! tokens, drainage, and the deployment data each task queue has seen.
//!
//! The Go server runs every deployment and every version as a system workflow
//! (`temporal-sys-worker-deployment:<name>`, `temporal-sys-worker-deployment-version:<name>:<build>`)
//! whose updates do the work. Here the same state is kept natively, in the shape of the Go
//! workflows' own state messages (`WorkerDeploymentLocalState`, `VersionLocalState`), and each
//! update is a plain function that makes the Go workflow's checks in the same order. The Go
//! deployment keeps one copy of a version's summary and the version workflow another; both are
//! kept, because they differ in places the API shows (drainage info, create time on sync).
//!
//! What a task queue knows ([`TqData`]) is what the Go matching service keeps in the queue's user
//! data: per deployment, the routing config last propagated to it and its versions. It is what
//! `DescribeTaskQueue` reports as versioning info, and what routing reads ([`Inner::tq_routing`]).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use prost::Message;
use tonic::Status;

use super::{Engine, Inner, QKind};
use crate::proto::temporal::api::deployment::v1 as dpb;
use crate::proto::temporal::server::api::deployment::v1 as ipb;
use crate::util::*;

pub const UNVERSIONED: &str = "__unversioned__";
const NAME_FIELD: &str = "WorkerDeploymentName";
const BUILD_FIELD: &str = "BuildID";
/// Go: `limit.maxIDLength` (255 in the Go server's development config, which the parity runs use).
const MAX_ID_LENGTH: usize = 255;
/// Go: len("temporal-sys-worker-deployment-version:"), shared by the two fields of a version id.
const VERSION_WF_ID_PREFIX_LEN: usize = 39;
const DEPLOYMENT_WF_PREFIX: &str = "temporal-sys-worker-deployment:";
const VERSION_WF_PREFIX: &str = "temporal-sys-worker-deployment-version:";
const AUTO_CREATE_PREFIX: &str = "_auto_create_";
/// Go dynamic config defaults: matching.maxDeployments, maxVersionsInDeployment,
/// maxTaskQueuesInDeploymentVersion, maxVersionsInTaskQueue.
pub const MAX_DEPLOYMENTS: usize = 100;
pub const MAX_VERSIONS: usize = 100;
pub const MAX_TASK_QUEUES: usize = 100;
pub const MAX_VERSIONS_IN_TASK_QUEUE: usize = 200;
const SYNC_BATCH_SIZE: i32 = 25;
/// Go: matching.wv.VersionDrainageStatusVisibilityGracePeriod and ...RefreshInterval.
const DRAINAGE_GRACE_MS: i64 = 3 * 60_000;
const DRAINAGE_REFRESH_MS: i64 = 3 * 60_000;
/// Go matching holds a poll this long before returning a registration error.
pub const REGISTER_ERROR_BACKOFF_MS: i64 = 5_000;
/// Go's poller history keeps a poller for 5 minutes.
const POLLER_TTL_MS: i64 = 5 * 60_000;
/// Go: frontend.visibilityMaxPageSize.
const MAX_PAGE_SIZE: i32 = 1000;
/// The default priority key (what the stats of a version's task queue are reported under).
const DEFAULT_PRIORITY_KEY: i32 = 3;

use enums::VersionDrainageStatus as Drain;
use enums::WorkerDeploymentVersionStatus as VStatus;

// ---------------- what a task queue knows ----------------

/// A task queue's deployment data (Go: the `DeploymentData` in the queue's user data, per type).
#[derive(Clone, PartialEq, Message)]
pub struct TqData {
    #[prost(map = "string, message", tag = "1")]
    pub deployments: HashMap<String, TqDeployment>,
}

/// One deployment, as a task queue knows it (Go: `WorkerDeploymentData`).
#[derive(Clone, PartialEq, Message)]
pub struct TqDeployment {
    /// The routing config last propagated to this queue (kept only if its revision is newer).
    #[prost(message, optional, tag = "1")]
    pub routing_config: Option<dpb::RoutingConfig>,
    /// Build id -> what the queue knows of that version.
    #[prost(map = "string, message", tag = "2")]
    pub versions: HashMap<String, ipb::WorkerDeploymentVersionData>,
}

/// Where a task queue sends new work, computed like the Go matching service does
/// (`CalculateTaskQueueVersioningInfo`). `None` versions mean unversioned.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TqRouting {
    pub current: Option<dpb::WorkerDeploymentVersion>,
    pub current_revision: i64,
    pub current_update_time: Option<prost_types::Timestamp>,
    /// Whether some version (or unversioned, when `ramping` is None) is ramping.
    pub is_ramping: bool,
    pub ramping: Option<dpb::WorkerDeploymentVersion>,
    pub ramp_percentage: f32,
    pub ramping_revision: i64,
    pub ramping_update_time: Option<prost_types::Timestamp>,
}

// ---------------- state ----------------

pub struct Dep {
    /// The Go deployment workflow's state.
    pub st: ipb::WorkerDeploymentLocalState,
    /// Build id -> the Go version workflow's state.
    pub versions: HashMap<String, ipb::VersionLocalState>,
    /// When the deployment last changed (the Go workflow continues as new on every change, and
    /// lists deployments by the start time of their latest run).
    pub touched_ms: i64,
}

#[derive(Default)]
pub struct State {
    deps: HashMap<(String, String), Dep>,
    tqs: HashMap<(String, String, i32), TqData>,
    /// Drainage checks to schedule once the current change is saved: (namespace, deployment,
    /// build id, when).
    pending_checks: Vec<(String, String, String, i64)>,
    /// Versions with a drainage check waiting on a timer.
    scheduled: HashSet<(String, String, String)>,
    /// Deleted deployments and versions (on the Go server, completed workflows: updates to them
    /// fail with "workflow execution already completed").
    /// -> when they were deleted (they expire after the namespace's retention, like Go's
    /// completed workflows).
    closed_deps: HashMap<(String, String), i64>,
    closed_versions: HashMap<(String, String, String), i64>,
    /// Rows changed by the current change, written with the engine's next save.
    dirty: HashSet<RowKey>,
    /// Each task queue's routing, computed from its deployment data (see [`Inner::tq_routing`]).
    routing: HashMap<(String, String, i32), TqRouting>,
    /// When tombstones and idle poller entries were last swept.
    last_sweep_ms: i64,
    /// Pollers per version and task queue: (namespace, task queue, type, deployment, build id)
    /// -> identity -> last poll (Go: the poller history of the version's physical queue).
    pollers: HashMap<VersionQueue, HashMap<String, i64>>,
}

/// A saved row: a deployment, a version or a task queue's deployment data.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
enum RowKey {
    Dep(String, String),
    Version(String, String, String),
    Tq(String, String, i32),
}

/// A deleted deployment's or version's row: a 0 byte (never the start of a saved state message)
/// and the time of the delete.
fn tombstone(ms: i64) -> Vec<u8> {
    let mut b = vec![0u8];
    b.extend_from_slice(&ms.to_be_bytes());
    b
}

fn tombstone_time(b: &[u8]) -> Option<i64> {
    match b {
        [] => Some(0),
        [0, rest @ ..] if rest.len() == 8 => Some(i64::from_be_bytes(rest.try_into().ok()?)),
        _ => None,
    }
}

/// How often tombstones and idle poller entries are swept.
const SWEEP_EVERY_MS: i64 = 60_000;

/// A version's queue: (namespace, task queue, type, deployment, build id).
type VersionQueue = (String, String, i32, String, String);

/// Go: an update sent to a workflow that has completed.
fn completed() -> Status {
    not_found("workflow execution already completed")
}

// ---------------- helpers ----------------

/// Go `ValidateDeploymentVersionFields`.
pub fn validate_field(field: &str, v: &str) -> R<()> {
    if v.is_empty() {
        return Err(invalid(format!("{field} cannot be empty")));
    }
    if v.len() > (MAX_ID_LENGTH - VERSION_WF_ID_PREFIX_LEN) / 2 {
        return Err(invalid(format!("size of {field} larger than the maximum allowed")));
    }
    if field == NAME_FIELD && v.contains('.') {
        return Err(invalid("worker deployment name cannot contain '.'"));
    }
    if field == NAME_FIELD && v.contains(':') {
        return Err(invalid("worker deployment name cannot contain ':'"));
    }
    if v.starts_with("__") {
        return Err(invalid(format!("{field} cannot start with '__'")));
    }
    Ok(())
}

fn validate_name(v: &str) -> R<()> {
    validate_field(NAME_FIELD, v)
}

fn validate_build(v: &str) -> R<()> {
    validate_field(BUILD_FIELD, v)
}

/// Go `WorkerDeploymentVersionFromStringV31`: "<name>.<build>" (or ':'), None for unversioned.
fn parse_v31(s: &str) -> Result<Option<(String, String)>, String> {
    if s == UNVERSIONED {
        return Ok(None);
    }
    // Go cuts at the first '.', and at the first ':' only when one comes before it; without a
    // '.', the whole string is the deployment name (and the build id is empty).
    let (dot, colon) = (s.find('.'), s.find(':'));
    let (before, after) = match (dot, colon) {
        (None, None) => {
            return Err(format!("expected delimiter ':' or '.' not found in version string {s}"));
        }
        (Some(d), Some(c)) if c < d => (&s[..c], &s[c + 1..]),
        (Some(d), _) => (&s[..d], &s[d + 1..]),
        (None, Some(_)) => (s, ""),
    };
    if before.is_empty() {
        return Err(format!("deployment name is empty in version string {s}"));
    }
    if after.is_empty() {
        return Err(format!("build id is empty in version string {s}"));
    }
    Ok(Some((before.to_string(), after.to_string())))
}

pub fn v31(d: &str, b: &str) -> String {
    format!("{d}.{b}")
}

fn v32(d: &str, b: &str) -> String {
    format!("{d}:{b}")
}

fn ext(d: &str, b: &str) -> dpb::WorkerDeploymentVersion {
    dpb::WorkerDeploymentVersion {
        deployment_name: d.to_string(),
        build_id: b.to_string(),
    }
}

/// Go `ExternalWorkerDeploymentVersionFromStringV31`: "" counts as unversioned (None).
pub fn ext_from_v31(s: &str) -> Option<dpb::WorkerDeploymentVersion> {
    let s = if s.is_empty() { UNVERSIONED } else { s };
    parse_v31(s).ok().flatten().map(|(d, b)| ext(&d, &b))
}

/// The v31 string of an API version (Go `ExternalWorkerDeploymentVersionToStringV31`).
pub fn ext_to_v31(v: &Option<dpb::WorkerDeploymentVersion>) -> String {
    match v {
        Some(v) => v31(&v.deployment_name, &v.build_id),
        None => UNVERSIONED.to_string(),
    }
}

/// Go's `%q` for the names in messages.
fn go_quote(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            '\r' => out.push_str("\\r"),
            c if (c as u32) < 0x20 || c as u32 == 0x7f => out.push_str(&format!("\\x{:02x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// A conflict token: the time of the change, as Go's `time.Time.MarshalBinary` writes it (UTC).
fn token_at(ms: i64) -> Vec<u8> {
    let secs = ms.div_euclid(1000) + 62_135_596_800;
    let nanos = (ms.rem_euclid(1000) * 1_000_000) as u32;
    let mut b = vec![1u8];
    b.extend_from_slice(&secs.to_be_bytes());
    b.extend_from_slice(&nanos.to_be_bytes());
    b.extend_from_slice(&[0xff, 0xff]);
    b
}

fn ts_ms(t: &Option<prost_types::Timestamp>) -> i64 {
    t.as_ref()
        .map(|t| t.seconds * 1000 + (t.nanos as i64) / 1_000_000)
        .unwrap_or(0)
}

/// Go's `AsTime()` of a possibly nil timestamp, for comparisons: nil is the Unix epoch.
fn ts_ns(t: &Option<prost_types::Timestamp>) -> i128 {
    t.as_ref()
        .map(|t| t.seconds as i128 * 1_000_000_000 + t.nanos as i128)
        .unwrap_or(0)
}

fn limit_error(msg: impl Into<String>) -> Status {
    status_with_detail(
        tonic::Code::ResourceExhausted,
        &msg.into(),
        "temporal.api.errordetails.v1.ResourceExhaustedFailure",
        &errordetails::ResourceExhaustedFailure {
            cause: enums::ResourceExhaustedCause::WorkerDeploymentLimits as i32,
            scope: enums::ResourceExhaustedScope::Namespace as i32,
        },
    )
}

fn failed(msg: impl Into<String>) -> Status {
    Status::failed_precondition(msg.into())
}

fn deployment_not_found(name: &str) -> Status {
    not_found(format!(
        "no Worker Deployment found with name '{name}'; does your Worker Deployment have pollers?"
    ))
}

fn version_not_found(name: &str, build: &str) -> Status {
    not_found(format!("build ID '{build}' not found in Worker Deployment '{name}'"))
}

fn manager_mismatch(manager: &str, identity: &str) -> Status {
    failed(format!(
        "ManagerIdentity '{manager}' is set and does not match user identity '{identity}'; to proceed, set your own identity as the ManagerIdentity, remove the ManagerIdentity, or wait for the other client to do so"
    ))
}

fn too_many_versions(version: &str) -> String {
    format!(
        "cannot add version {version} since maximum number of versions ({MAX_VERSIONS}) have been registered in the deployment"
    )
}

fn drainage_status(d: &Option<dpb::VersionDrainageInfo>) -> i32 {
    d.as_ref().map(|d| d.status).unwrap_or(0)
}

fn new_version_state(name: &str, build: &str, now: i64, identity: &str, status: VStatus) -> ipb::VersionLocalState {
    ipb::VersionLocalState {
        version: Some(ipb::WorkerDeploymentVersion {
            deployment_name: name.to_string(),
            build_id: build.to_string(),
        }),
        create_time: Some(ts_from_ms(now)),
        drainage_info: Some(Default::default()),
        sync_batch_size: SYNC_BATCH_SIZE,
        last_modifier_identity: identity.to_string(),
        status: status as i32,
        ..Default::default()
    }
}

/// Go `versionStateToSummary`.
fn version_summary(v: &ipb::VersionLocalState) -> ipb::WorkerDeploymentVersionSummary {
    let (d, b) = vid(v);
    #[allow(deprecated)]
    ipb::WorkerDeploymentVersionSummary {
        version: v31(&d, &b),
        create_time: v.create_time,
        drainage_status: drainage_status(&v.drainage_info),
        drainage_info: v.drainage_info,
        routing_update_time: v.routing_update_time,
        current_since_time: v.current_since_time,
        ramping_since_time: v.ramping_since_time,
        first_activation_time: v.first_activation_time,
        last_current_time: v.last_current_time,
        last_deactivation_time: v.last_deactivation_time,
        status: v.status,
        compute_config: v.compute_config.clone(),
        compute_status: v.compute_status.clone(),
        ..Default::default()
    }
}

fn vid(v: &ipb::VersionLocalState) -> (String, String) {
    let x = v.version.clone().unwrap_or_default();
    (x.deployment_name, x.build_id)
}

/// The version summary as the deployment's memo and the API show it.
fn api_summary(
    s: &ipb::WorkerDeploymentVersionSummary,
    with_drainage_status: bool,
) -> dpb::worker_deployment_info::WorkerDeploymentVersionSummary {
    #[allow(deprecated)]
    dpb::worker_deployment_info::WorkerDeploymentVersionSummary {
        version: s.version.clone(),
        deployment_version: ext_from_v31(&s.version),
        status: s.status,
        create_time: s.create_time,
        drainage_status: if with_drainage_status {
            drainage_status(&s.drainage_info)
        } else {
            0
        },
        drainage_info: s.drainage_info,
        current_since_time: s.current_since_time,
        ramping_since_time: s.ramping_since_time,
        routing_update_time: s.routing_update_time,
        first_activation_time: s.first_activation_time,
        last_current_time: s.last_current_time,
        last_deactivation_time: s.last_deactivation_time,
        compute_config: s.compute_config.clone(),
        compute_status: s.compute_status.clone(),
    }
}

/// The deployment's version summaries, oldest first (Go `sortedSummaries`; equal create times
/// keep the order of their keys).
fn sorted_summaries(st: &ipb::WorkerDeploymentLocalState) -> Vec<&ipb::WorkerDeploymentVersionSummary> {
    let mut keys: Vec<&String> = st.versions.keys().collect();
    keys.sort();
    let mut out: Vec<_> = keys.into_iter().map(|k| &st.versions[k]).collect();
    out.sort_by_key(|s| ts_ns(&s.create_time));
    out
}

#[allow(deprecated)]
fn rc_current(st: &ipb::WorkerDeploymentLocalState) -> String {
    st.routing_config
        .as_ref()
        .map(|r| r.current_version.clone())
        .unwrap_or_default()
}

#[allow(deprecated)]
fn rc_ramping(st: &ipb::WorkerDeploymentLocalState) -> String {
    st.routing_config
        .as_ref()
        .map(|r| r.ramping_version.clone())
        .unwrap_or_default()
}

fn unversioned_or_empty(s: &str) -> bool {
    s == UNVERSIONED || s.is_empty()
}

/// Go `HasDeploymentVersion`: the queue has the version (and it isn't marked deleted).
fn tq_has_version(data: &TqData, v: &Option<dpb::WorkerDeploymentVersion>) -> bool {
    let Some(v) = v else { return false };
    data.deployments
        .get(&v.deployment_name)
        .and_then(|d| d.versions.get(&v.build_id))
        .is_some_and(|x| !x.deleted)
}

/// Go `CalculateTaskQueueVersioningInfo` over the new-format deployment data.
fn calc_routing(data: Option<&TqData>) -> (TqRouting, bool) {
    let Some(data) = data else {
        return (TqRouting::default(), false);
    };
    let mut versioned_cur: Option<&dpb::RoutingConfig> = None;
    let mut unversioned_cur: Option<&dpb::RoutingConfig> = None;
    let mut versioned_ramp: Option<&dpb::RoutingConfig> = None;
    let mut unversioned_ramp: Option<&dpb::RoutingConfig> = None;
    let mut names: Vec<&String> = data.deployments.keys().collect();
    names.sort();
    let cur_t = |r: Option<&dpb::RoutingConfig>| ts_ns(&r.and_then(|r| r.current_version_changed_time));
    let ramp_t = |r: Option<&dpb::RoutingConfig>| ts_ns(&r.and_then(|r| r.ramping_version_percentage_changed_time));
    for n in names {
        let Some(rc) = data.deployments[n].routing_config.as_ref() else {
            // A nil config has no current or ramping version and no times: it never wins.
            continue;
        };
        let tc = ts_ns(&rc.current_version_changed_time);
        if tq_has_version(data, &rc.current_deployment_version) {
            if tc > cur_t(versioned_cur) {
                versioned_cur = Some(rc);
            }
        } else if rc.current_deployment_version.is_none() && tc > cur_t(unversioned_cur) {
            unversioned_cur = Some(rc);
        }
        let tr = ts_ns(&rc.ramping_version_percentage_changed_time);
        if tq_has_version(data, &rc.ramping_deployment_version) {
            if tr > ramp_t(versioned_ramp) {
                versioned_ramp = Some(rc);
            }
        } else if rc.ramping_deployment_version.is_none() && tr > ramp_t(unversioned_ramp) {
            unversioned_ramp = Some(rc);
        }
    }
    let cur = versioned_cur.or(unversioned_cur);
    let ramp = versioned_ramp.or(unversioned_ramp);
    let ramping = ramp.and_then(|r| r.ramping_deployment_version.clone());
    let pct = ramp.map(|r| r.ramping_version_percentage).unwrap_or(0.0);
    let epoch = Some(prost_types::Timestamp::default());
    (
        TqRouting {
            current: cur.and_then(|r| r.current_deployment_version.clone()),
            current_revision: cur.map(|r| r.revision_number).unwrap_or(0),
            current_update_time: cur.and_then(|r| r.current_version_changed_time).or(epoch),
            is_ramping: !(ramping.is_none() && pct == 0.0),
            ramping,
            ramp_percentage: pct,
            ramping_revision: ramp.map(|r| r.revision_number).unwrap_or(0),
            ramping_update_time: ramp.and_then(|r| r.ramping_version_percentage_changed_time).or(epoch),
        },
        true,
    )
}

fn qtype(k: QKind) -> i32 {
    match k {
        QKind::Workflow => enums::TaskQueueType::Workflow as i32,
        QKind::Activity => enums::TaskQueueType::Activity as i32,
    }
}

/// The task queues of a version, as (name, type), sorted.
fn version_tqs(v: &ipb::VersionLocalState) -> Vec<(String, i32)> {
    let mut out: Vec<(String, i32)> = v
        .task_queue_families
        .iter()
        .flat_map(|(n, f)| f.task_queues.keys().map(move |t| (n.clone(), *t)))
        .collect();
    out.sort();
    out
}

/// Outcome of the Go deployment workflow's delete-version validator.
enum DeleteCheck {
    Ok,
    /// The version isn't in the deployment (the client treats this as done).
    NotInDeployment,
}

// ---------------- the engine side ----------------

impl Inner {
    /// Load every deployment, version and task queue's deployment data (at startup). Rows left
    /// without their deployment (or version) are dropped.
    pub fn load_deployments(&mut self) -> anyhow::Result<()> {
        for (ns, name, touched_ms, data) in self.store.load_deployments()? {
            self.put_dep_row(&ns, &name, Some((touched_ms, data)))?;
        }
        for (ns, dep, build, data) in self.store.load_deployment_versions()? {
            self.put_version_row(&ns, &dep, &build, Some(data))?;
        }
        for (ns, tq, t, data) in self.store.load_deployment_tqs()? {
            self.put_tq_row(&ns, &tq, t, Some(data))?;
        }
        Ok(())
    }

    /// Put a saved deployment row in memory (None: there is none).
    fn put_dep_row(&mut self, ns: &str, name: &str, row: Option<(i64, Vec<u8>)>) -> anyhow::Result<()> {
        let k = (ns.to_string(), name.to_string());
        self.deployments.closed_deps.remove(&k);
        let versions = self.deployments.deps.remove(&k).map(|d| d.versions).unwrap_or_default();
        let Some((touched_ms, data)) = row else {
            return Ok(());
        };
        if let Some(at) = tombstone_time(&data) {
            self.deployments.closed_deps.insert(k, at);
            return Ok(());
        }
        let st = ipb::WorkerDeploymentLocalState::decode(data.as_slice())?;
        self.deployments.deps.insert(
            k,
            Dep {
                st,
                versions,
                touched_ms,
            },
        );
        Ok(())
    }

    fn put_version_row(&mut self, ns: &str, dep: &str, build: &str, row: Option<Vec<u8>>) -> anyhow::Result<()> {
        let k = (ns.to_string(), dep.to_string(), build.to_string());
        self.deployments.closed_versions.remove(&k);
        if let Some(d) = self.dep_mut(ns, dep) {
            d.versions.remove(build);
        }
        let Some(data) = row else { return Ok(()) };
        if let Some(at) = tombstone_time(&data) {
            self.deployments.closed_versions.insert(k, at);
            return Ok(());
        }
        let v = ipb::VersionLocalState::decode(data.as_slice())?;
        if self.dep(ns, dep).is_none() {
            // An orphan: its deployment is gone.
            self.deployments.dirty.insert(RowKey::Version(k.0, k.1, k.2));
            return Ok(());
        }
        if drainage_status(&v.drainage_info) == Drain::Draining as i32 {
            let due = self.drainage_due(&v);
            self.deployments
                .pending_checks
                .push((ns.to_string(), dep.to_string(), build.to_string(), due));
        }
        self.dep_mut(ns, dep)
            .expect("checked")
            .versions
            .insert(build.to_string(), v);
        Ok(())
    }

    fn put_tq_row(&mut self, ns: &str, tq: &str, t: i32, row: Option<Vec<u8>>) -> anyhow::Result<()> {
        let k = (ns.to_string(), tq.to_string(), t);
        self.deployments.tqs.remove(&k);
        if let Some(data) = row {
            let mut d = TqData::decode(data.as_slice())?;
            // Versions whose deployment or version state is gone are orphans.
            let before = d.clone();
            d.deployments.retain(|name, dd| {
                let dep = self.deployments.deps.get(&(ns.to_string(), name.clone()));
                dd.versions
                    .retain(|b, _| dep.is_some_and(|x| x.versions.contains_key(b)));
                !dd.versions.is_empty()
            });
            if d != before {
                self.deployments.dirty.insert(RowKey::Tq(k.0.clone(), k.1.clone(), t));
            }
            if !d.deployments.is_empty() {
                self.deployments.tqs.insert(k.clone(), d);
            }
        }
        self.refresh_routing(ns, tq, t);
        Ok(())
    }

    fn save_dep(&mut self, ns: &str, name: &str) -> R<()> {
        self.deployments
            .dirty
            .insert(RowKey::Dep(ns.to_string(), name.to_string()));
        Ok(())
    }

    fn save_version(&mut self, ns: &str, name: &str, build: &str) -> R<()> {
        self.deployments
            .dirty
            .insert(RowKey::Version(ns.to_string(), name.to_string(), build.to_string()));
        Ok(())
    }

    fn save_tq(&mut self, ns: &str, tq: &str, t: i32) -> R<()> {
        self.deployments
            .dirty
            .insert(RowKey::Tq(ns.to_string(), tq.to_string(), t));
        self.refresh_routing(ns, tq, t);
        Ok(())
    }

    /// Queue the rows the current change touched for the engine's save (from `commit`): one
    /// transaction for the whole change.
    pub fn stage_deployments(&mut self) {
        if self.deployments.dirty.is_empty() {
            return;
        }
        let mut keys: Vec<RowKey> = self.deployments.dirty.drain().collect();
        // Deterministic order: deployments, versions, then task queues.
        keys.sort_by_key(|k| match k {
            RowKey::Dep(..) => 0,
            RowKey::Version(..) => 1,
            RowKey::Tq(..) => 2,
        });
        let rows: Vec<crate::store::DeploymentWrite> = keys.into_iter().map(|k| self.row_of(k)).collect();
        self.store.queue_deployment_rows(rows);
    }

    fn row_of(&self, k: RowKey) -> crate::store::DeploymentWrite {
        use crate::store::DeploymentWrite as W;
        let ds = &self.deployments;
        match k {
            RowKey::Dep(ns, name) => {
                let key = (ns.clone(), name.clone());
                let (touched_ms, data) = match (ds.deps.get(&key), ds.closed_deps.get(&key)) {
                    (Some(d), _) => (d.touched_ms, Some(d.st.encode_to_vec())),
                    (None, Some(at)) => (*at, Some(tombstone(*at))),
                    (None, None) => (0, None),
                };
                W::Deployment {
                    ns,
                    name,
                    touched_ms,
                    data,
                }
            }
            RowKey::Version(ns, dep, build) => {
                let v = ds
                    .deps
                    .get(&(ns.clone(), dep.clone()))
                    .and_then(|d| d.versions.get(&build));
                let closed = ds.closed_versions.get(&(ns.clone(), dep.clone(), build.clone()));
                let data = match (v, closed) {
                    (Some(v), _) => Some(v.encode_to_vec()),
                    (None, Some(at)) => Some(tombstone(*at)),
                    (None, None) => None,
                };
                W::Version {
                    ns,
                    deployment: dep,
                    build_id: build,
                    data,
                }
            }
            RowKey::Tq(ns, tq, t) => {
                let data = ds.tqs.get(&(ns.clone(), tq.clone(), t)).map(|d| d.encode_to_vec());
                W::TaskQueue {
                    ns,
                    tq,
                    task_type: t,
                    data,
                }
            }
        }
    }

    /// After a failed save: drop the rows it left queued and put those parts of the state back
    /// as they are saved, so memory never holds a change that isn't on disk. A row that can't be
    /// read back counts as absent.
    pub fn restore_unsaved_deployments(&mut self) {
        use crate::store::DeploymentWrite as W;
        let rows = self.store.take_pending_deployment_rows();
        if rows.is_empty() {
            return;
        }
        self.deployments.dirty.clear();
        let mut errors = Vec::new();
        let mut note = |r: anyhow::Result<()>| {
            if let Err(e) = r {
                errors.push(e);
            }
        };
        for w in &rows {
            if let W::Deployment { ns, name, .. } = w {
                let row = self.store.load_deployment(ns, name).unwrap_or_else(|e| {
                    tracing::error!("reading deployment {name} back: {e:#}");
                    None
                });
                note(self.put_dep_row(ns, name, row));
                // Its versions come back with it.
                if self.dep(ns, name).is_some() {
                    for (n, d, b, data) in self.store.load_deployment_versions().unwrap_or_default() {
                        if n == *ns && d == *name {
                            note(self.put_version_row(&n, &d, &b, Some(data)));
                        }
                    }
                }
            }
        }
        for w in &rows {
            match w {
                W::Version {
                    ns,
                    deployment,
                    build_id,
                    ..
                } => {
                    let row = self
                        .store
                        .load_deployment_version(ns, deployment, build_id)
                        .unwrap_or_default();
                    note(self.put_version_row(ns, deployment, build_id, row));
                }
                W::TaskQueue { ns, tq, task_type, .. } => {
                    let row = self.store.load_deployment_tq(ns, tq, *task_type).unwrap_or_default();
                    note(self.put_tq_row(ns, tq, *task_type, row));
                }
                W::Deployment { .. } => {}
            }
        }
        for e in errors {
            tracing::error!("reloading worker deployments after a failed save: {e:#}");
        }
        // Orphans found on the way are removed by the next save.
    }

    /// Forget tombstones older than their namespace's retention, and poller entries nobody
    /// polled for 5 minutes (at most once a minute).
    fn sweep(&mut self, now: i64) {
        if now - self.deployments.last_sweep_ms < SWEEP_EVERY_MS {
            return;
        }
        self.deployments.last_sweep_ms = now;
        let retention = |i: &Inner, ns: &str| -> i64 {
            i.namespaces
                .get(ns)
                .and_then(|e| e.desc.config.as_ref())
                .map(|c| dur_ms(&c.workflow_execution_retention_ttl))
                .filter(|ms| *ms > 0)
                .unwrap_or(24 * 3600 * 1000)
        };
        let deps: Vec<_> = self
            .deployments
            .closed_deps
            .iter()
            .filter(|((ns, _), at)| **at + retention(self, ns) < now)
            .map(|(k, _)| k.clone())
            .collect();
        for k in deps {
            self.deployments.closed_deps.remove(&k);
            self.deployments.dirty.insert(RowKey::Dep(k.0, k.1));
        }
        let versions: Vec<_> = self
            .deployments
            .closed_versions
            .iter()
            .filter(|((ns, _, _), at)| **at + retention(self, ns) < now)
            .map(|(k, _)| k.clone())
            .collect();
        for k in versions {
            self.deployments.closed_versions.remove(&k);
            self.deployments.dirty.insert(RowKey::Version(k.0, k.1, k.2));
        }
        let cutoff = now - POLLER_TTL_MS;
        self.deployments.pollers.retain(|_, p| {
            p.retain(|_, seen| *seen > cutoff);
            !p.is_empty()
        });
    }

    /// What an update to a deployment that isn't running gets (Go: from the history service).
    fn missing_dep(&self, ns: &str, name: &str) -> Status {
        if self
            .deployments
            .closed_deps
            .contains_key(&(ns.to_string(), name.to_string()))
        {
            completed()
        } else {
            wf_not_found(&format!("{DEPLOYMENT_WF_PREFIX}{name}"), "")
        }
    }

    fn dep(&self, ns: &str, name: &str) -> Option<&Dep> {
        self.deployments.deps.get(&(ns.to_string(), name.to_string()))
    }

    fn dep_mut(&mut self, ns: &str, name: &str) -> Option<&mut Dep> {
        self.deployments.deps.get_mut(&(ns.to_string(), name.to_string()))
    }

    fn count_deps(&self, ns: &str) -> usize {
        self.deployments.deps.keys().filter(|(n, _)| n == ns).count()
    }

    fn touch(&mut self, ns: &str, name: &str, now: i64) {
        if let Some(d) = self.dep_mut(ns, name) {
            // Strictly increasing, so the latest change lists first even within a millisecond.
            d.touched_ms = now.max(d.touched_ms + 1);
        }
    }

    /// A new deployment (Go: the deployment workflow's first run).
    fn new_dep(&mut self, ns: &str, name: &str, request_id: &str, identity: &str, now: i64) {
        // After a delete, strictly after the old run's last change.
        let k = (ns.to_string(), name.to_string());
        let now = now.max(self.deployments.closed_deps.get(&k).map_or(0, |at| at + 1));
        #[allow(deprecated)]
        let st = ipb::WorkerDeploymentLocalState {
            create_time: Some(ts_from_ms(now)),
            routing_config: Some(dpb::RoutingConfig {
                current_version: UNVERSIONED.to_string(),
                ..Default::default()
            }),
            conflict_token: token_at(now),
            last_modifier_identity: identity.to_string(),
            sync_batch_size: SYNC_BATCH_SIZE,
            create_request_id: request_id.to_string(),
            ..Default::default()
        };
        self.deployments.closed_deps.remove(&(ns.to_string(), name.to_string()));
        self.deployments.deps.insert(
            (ns.to_string(), name.to_string()),
            Dep {
                st,
                versions: HashMap::new(),
                touched_ms: 0,
            },
        );
        self.touch(ns, name, now);
    }

    /// Start the deployment if it isn't running, within the namespace's limit (Go
    /// `updateWithStartWorkerDeployment`).
    fn ensure_dep(&mut self, ns: &str, name: &str, request_id: &str, now: i64) -> R<()> {
        validate_name(name)?;
        if self.dep(ns, name).is_none() {
            if self.count_deps(ns) >= MAX_DEPLOYMENTS {
                return Err(limit_error(format!(
                    "reached maximum deployments in namespace ({MAX_DEPLOYMENTS})"
                )));
            }
            self.new_dep(ns, name, request_id, "", now);
            // Saved whatever the update that started it does next (Go: update-with-start).
            self.save_dep(ns, name)?;
        }
        Ok(())
    }

    // ---------- create ----------

    pub fn create_worker_deployment(&mut self, ns: &str, name: &str, identity: &str, request_id: &str) -> R<Vec<u8>> {
        validate_name(name)?;
        if let Some(d) = self.dep(ns, name) {
            if d.st.create_request_id == request_id {
                return Ok(d.st.conflict_token.clone());
            }
            let auto = if d.st.create_request_id.starts_with(AUTO_CREATE_PREFIX) {
                " (auto-created from worker polls)"
            } else {
                ""
            };
            return Err(Status::already_exists(format!(
                "Worker Deployment with name {} already exists{auto}",
                go_quote(name)
            )));
        }
        if self.count_deps(ns) >= MAX_DEPLOYMENTS {
            return Err(limit_error(format!(
                "reached maximum deployments in namespace ({MAX_DEPLOYMENTS})"
            )));
        }
        let now = now_ms();
        self.new_dep(ns, name, request_id, identity, now);
        self.save_dep(ns, name)?;
        Ok(self.dep(ns, name).expect("created").st.conflict_token.clone())
    }

    pub fn create_worker_deployment_version(
        &mut self,
        ns: &str,
        name: &str,
        build: &str,
        identity: &str,
        request_id: &str,
        with_compute_config: bool,
    ) -> R<()> {
        validate_name(name)?;
        validate_build(build)?;
        let key = v31(name, build);
        let d = self.dep(ns, name).ok_or_else(|| deployment_not_found(name))?;
        if let Some(s) = d.st.versions.get(&key) {
            if s.create_request_id == request_id {
                return Ok(());
            }
            return Err(Status::already_exists(format!(
                "Worker Deployment Version {} already exists",
                go_quote(&key)
            )));
        }
        let now = now_ms();
        let full = d.st.versions.len() >= MAX_VERSIONS;
        // From here on the Go handler holds its lock: even a failure counts as a change.
        self.touch(ns, name, now);
        if full && self.try_delete_version(ns, name, now).is_err() {
            self.save_dep(ns, name)?;
            return Err(limit_error(too_many_versions(&key)));
        }
        if with_compute_config {
            self.save_dep(ns, name)?;
            return Err(failed(format!("worker controller is disabled in namespace {ns}")));
        }
        let v = new_version_state(name, build, now, identity, VStatus::Created);
        self.deployments
            .closed_versions
            .remove(&(ns.to_string(), name.to_string(), build.to_string()));
        let d = self.dep_mut(ns, name).expect("checked");
        d.versions.insert(build.to_string(), v);
        d.st.versions.insert(
            key.clone(),
            ipb::WorkerDeploymentVersionSummary {
                version: key,
                create_time: Some(ts_from_ms(now)),
                status: VStatus::Created as i32,
                create_request_id: request_id.to_string(),
                ..Default::default()
            },
        );
        self.touch(ns, name, now);
        self.save_version(ns, name, build)?;
        self.save_dep(ns, name)
    }

    /// Add a version the deployment hasn't seen (Go `addVersionToWorkerDeployment`), making room
    /// by deleting the oldest deletable version when the deployment is full.
    fn add_version(&mut self, ns: &str, name: &str, key: &str, now: i64) -> Result<(), String> {
        let d = self.dep(ns, name).expect("exists");
        if d.st.versions.contains_key(key) {
            return Ok(());
        }
        if d.st.versions.len() >= MAX_VERSIONS && self.try_delete_version(ns, name, now).is_err() {
            return Err(too_many_versions(key));
        }
        let d = self.dep_mut(ns, name).expect("exists");
        d.st.versions.insert(
            key.to_string(),
            ipb::WorkerDeploymentVersionSummary {
                version: key.to_string(),
                create_time: Some(ts_from_ms(now)),
                status: VStatus::Inactive as i32,
                ..Default::default()
            },
        );
        Ok(())
    }

    /// Start a version's state if it has none (Go: start the version workflow).
    fn start_version(&mut self, ns: &str, name: &str, build: &str, identity: &str, status: VStatus, now: i64) {
        self.deployments
            .closed_versions
            .remove(&(ns.to_string(), name.to_string(), build.to_string()));
        let d = self.dep_mut(ns, name).expect("exists");
        d.versions
            .entry(build.to_string())
            .or_insert_with(|| new_version_state(name, build, now, identity, status));
    }

    // ---------- registration from polls ----------

    /// Whether a poll from this version on this queue needs registering (Go matching skips the
    /// registration when the queue's user data already has the version).
    pub fn needs_registration(&self, ns: &str, tq: &str, t: i32, name: &str, build: &str) -> bool {
        let data = self.deployments.tqs.get(&(ns.to_string(), tq.to_string(), t));
        !data.is_some_and(|d| tq_has_version(d, &Some(ext(name, build))))
    }

    /// Register a poller's version on a task queue (Go: matching's
    /// `ensureRegisteredInDeploymentVersion` and the register-worker updates of the deployment
    /// and version workflows).
    pub fn register_worker(&mut self, ns: &str, tq: &str, t: i32, name: &str, build: &str) -> R<()> {
        if !self.needs_registration(ns, tq, t, name, build) {
            return Ok(());
        }
        let in_queue: usize = self
            .deployments
            .tqs
            .get(&(ns.to_string(), tq.to_string(), t))
            .map(|d| d.deployments.values().map(|x| x.versions.len()).sum())
            .unwrap_or(0);
        if in_queue > MAX_VERSIONS_IN_TASK_QUEUE {
            return Err(limit_error(format!(
                "exceeding maximum number of Deployment Versions in this task queue (limit = {MAX_VERSIONS_IN_TASK_QUEUE})"
            )));
        }
        validate_build(build)?;
        let now = now_ms();
        let request_id = format!("{AUTO_CREATE_PREFIX}{}-{}-{t}", new_id(), new_id());
        self.ensure_dep(ns, name, &request_id, now)?;
        let key = v31(name, build);
        let res = self.add_version(ns, name, &key, now);
        // The deployment workflow keeps what it did before failing.
        self.touch(ns, name, now);
        if let Err(msg) = res {
            self.save_dep(ns, name)?;
            return Err(limit_error(msg));
        }
        self.start_version(ns, name, build, "", VStatus::Inactive, now);
        let d = self.dep_mut(ns, name).expect("exists");
        let v = d.versions.get_mut(build).expect("started");
        let has_family = v.task_queue_families.contains_key(tq);
        if !v
            .task_queue_families
            .get(tq)
            .is_some_and(|f| f.task_queues.contains_key(&t))
        {
            if !has_family && v.task_queue_families.len() >= MAX_TASK_QUEUES {
                self.save_dep(ns, name)?;
                return Err(limit_error(format!(
                    "cannot add task queue {tq} since maximum number of task queues ({MAX_TASK_QUEUES}) have been registered in deployment"
                )));
            }
            v.task_queue_families
                .entry(tq.to_string())
                .or_default()
                .task_queues
                .insert(t, Default::default());
            if v.status == VStatus::Created as i32 {
                v.status = VStatus::Inactive as i32;
            }
        }
        let vdata = ipb::WorkerDeploymentVersionData {
            revision_number: v.revision_number,
            update_time: Some(ts_from_ms(now)),
            deleted: false,
            status: v.status,
        };
        let rc = d.st.routing_config.clone();
        if let Some(s) = d.st.versions.get_mut(&key)
            && s.status == VStatus::Created as i32
        {
            s.status = VStatus::Inactive as i32;
        }
        self.sync_tq(ns, tq, t, name, rc.as_ref(), Some((build, vdata)))?;
        self.save_version(ns, name, build)?;
        self.save_dep(ns, name)
    }

    /// Propagate a deployment's routing config and a version's data to one task queue (Go:
    /// matching's `SyncDeploymentUserData`, with its revision checks).
    fn sync_tq(
        &mut self,
        ns: &str,
        tq: &str,
        t: i32,
        name: &str,
        rc: Option<&dpb::RoutingConfig>,
        version: Option<(&str, ipb::WorkerDeploymentVersionData)>,
    ) -> R<()> {
        let data = self
            .deployments
            .tqs
            .entry((ns.to_string(), tq.to_string(), t))
            .or_default();
        let dd = data.deployments.entry(name.to_string()).or_default();
        if let Some(rc) = rc {
            let have = dd.routing_config.as_ref().map(|r| r.revision_number).unwrap_or(0);
            if rc.revision_number > have {
                dd.routing_config = Some(rc.clone());
            }
        }
        if let Some((build, vd)) = version {
            let stale = dd
                .versions
                .get(build)
                .is_some_and(|x| x.revision_number > vd.revision_number);
            if !stale {
                dd.versions.insert(build.to_string(), vd);
            }
        }
        self.save_tq(ns, tq, t)
    }

    /// Remove a version from its task queues (Go: forget-version syncs), dropping a queue's
    /// deployment entry once it has no versions left.
    fn forget_version(&mut self, ns: &str, name: &str, build: &str, tqs: &[(String, i32)]) -> R<()> {
        for (tq, t) in tqs {
            let k = (ns.to_string(), tq.clone(), *t);
            let Some(data) = self.deployments.tqs.get_mut(&k) else {
                continue;
            };
            if let Some(dd) = data.deployments.get_mut(name)
                && dd.versions.remove(build).is_some()
                && dd.versions.is_empty()
            {
                data.deployments.remove(name);
            }
            if data.deployments.is_empty() {
                self.deployments.tqs.remove(&k);
            }
            self.save_tq(ns, tq, *t)?;
        }
        Ok(())
    }

    // ---------- delete ----------

    /// Go's delete-version validator in the deployment workflow.
    fn check_delete(&self, ns: &str, name: &str, key: &str, identity: &str, server: bool) -> R<DeleteCheck> {
        let d = self.dep(ns, name).expect("exists");
        if !d.st.versions.contains_key(key) {
            return Ok(DeleteCheck::NotInDeployment);
        }
        if rc_current(&d.st) == key || rc_ramping(&d.st) == key {
            let (dn, b) = parse_v31(key).ok().flatten().unwrap_or_default();
            return Err(failed(format!(
                "version '{}' cannot be deleted since it is current or ramping",
                v32(&dn, &b)
            )));
        }
        if !server && !d.st.manager_identity.is_empty() && d.st.manager_identity != identity {
            return Err(manager_mismatch(&d.st.manager_identity, identity));
        }
        Ok(DeleteCheck::Ok)
    }

    /// Whether any of the version's task queues had a poller from this version in the last
    /// 5 minutes.
    fn version_has_pollers(&self, ns: &str, name: &str, build: &str, tqs: &[(String, i32)]) -> bool {
        let cutoff = now_ms() - POLLER_TTL_MS;
        tqs.iter().any(|(tq, t)| {
            let k = (ns.to_string(), tq.clone(), *t, name.to_string(), build.to_string());
            self.deployments
                .pollers
                .get(&k)
                .is_some_and(|p| p.values().any(|seen| *seen > cutoff))
        })
    }

    /// Remember a poll from a version on a task queue (Go: the version queue's poller history).
    pub fn note_version_poller(&mut self, ns: &str, tq: &str, t: i32, name: &str, build: &str, identity: &str) {
        // Go records a poller only when it has an identity
        // (task_queue_partition_manager.go: `hasIdentity && identity != ""`).
        if identity.is_empty() {
            return;
        }
        let now = now_ms();
        let k = (ns.to_string(), tq.to_string(), t, name.to_string(), build.to_string());
        let p = self.deployments.pollers.entry(k).or_default();
        p.retain(|_, seen| *seen > now - POLLER_TTL_MS);
        p.insert(identity.to_string(), now);
    }

    /// Delete a version once the deployment allowed it (Go `deleteVersion` and the version
    /// workflow's delete handler).
    #[allow(clippy::too_many_arguments)]
    fn delete_version_now(
        &mut self,
        ns: &str,
        name: &str,
        build: &str,
        identity: &str,
        skip_drainage: bool,
        server: bool,
        now: i64,
    ) -> R<()> {
        if !server {
            // The Go handler holds its lock from here: even a refusal counts as a change.
            self.touch(ns, name, now);
            self.save_dep(ns, name)?;
        }
        let tqs = match self.dep(ns, name).and_then(|d| d.versions.get(build)) {
            Some(v) => {
                if !skip_drainage && drainage_status(&v.drainage_info) == Drain::Draining as i32 {
                    return Err(failed(format!(
                        "version '{}' cannot be deleted since it is draining",
                        v32(name, build)
                    )));
                }
                let tqs = version_tqs(v);
                if self.version_has_pollers(ns, name, build, &tqs) {
                    return Err(failed(format!(
                        "version '{}' cannot be deleted since it has active pollers",
                        v32(name, build)
                    )));
                }
                tqs
            }
            None => vec![],
        };
        self.forget_version(ns, name, build, &tqs)?;
        let d = self.dep_mut(ns, name).expect("exists");
        d.versions.remove(build);
        d.st.versions.remove(&v31(name, build));
        if !server {
            d.st.last_modifier_identity = identity.to_string();
        }
        let k = (ns.to_string(), name.to_string(), build.to_string());
        self.deployments.scheduled.remove(&k);
        self.deployments.closed_versions.insert(k, now);
        self.deployments
            .pollers
            .retain(|(n, _, _, d, b), _| !(n == ns && d == name && b == build));
        self.touch(ns, name, now);
        self.save_version(ns, name, build)?;
        self.save_dep(ns, name)
    }

    /// Make room for a new version: delete the oldest version that may be deleted (Go
    /// `tryDeleteVersion`).
    fn try_delete_version(&mut self, ns: &str, name: &str, now: i64) -> R<()> {
        let keys: Vec<String> = sorted_summaries(&self.dep(ns, name).expect("exists").st)
            .into_iter()
            .map(|s| s.version.clone())
            .collect();
        for key in keys {
            if !matches!(self.check_delete(ns, name, &key, "", true), Ok(DeleteCheck::Ok)) {
                continue;
            }
            let Some((_, b)) = parse_v31(&key).ok().flatten() else {
                continue;
            };
            if self
                .delete_version_now(ns, name, &b, "try-delete-for-add-version", false, true, now)
                .is_ok()
            {
                return Ok(());
            }
        }
        Err(failed(
            "could not add version: too many versions in deployment and none are eligible for deletion",
        ))
    }

    pub fn delete_worker_deployment_version(
        &mut self,
        ns: &str,
        version: &str,
        skip_drainage: bool,
        identity: &str,
    ) -> R<()> {
        let (name, build) = match parse_v31(version) {
            Ok(v) => v.unwrap_or_default(),
            Err(_) => {
                return Err(invalid(format!(
                    "invalid version string {}, expected format is \"<deployment_name>.<build_id>\"",
                    go_quote(version)
                )));
            }
        };
        let identity = if identity.is_empty() {
            new_id()
        } else {
            identity.to_string()
        };
        validate_name(&name)?;
        if self.dep(ns, &name).is_none() {
            return Err(self.missing_dep(ns, &name));
        }
        let key = v31(&name, &build);
        match self.check_delete(ns, &name, &key, &identity, false)? {
            DeleteCheck::NotInDeployment => Ok(()),
            DeleteCheck::Ok => self.delete_version_now(ns, &name, &build, &identity, skip_drainage, false, now_ms()),
        }
    }

    pub fn delete_worker_deployment(&mut self, ns: &str, name: &str) -> R<()> {
        validate_name(name)?;
        let Some(d) = self.dep(ns, name) else {
            return Ok(());
        };
        if !d.st.versions.is_empty() {
            return Err(failed("deployment has versions, can't be deleted"));
        }
        self.deployments.deps.remove(&(ns.to_string(), name.to_string()));
        self.deployments
            .closed_deps
            .insert((ns.to_string(), name.to_string()), now_ms());
        self.save_dep(ns, name)
    }

    // ---------- manager ----------

    pub fn set_worker_deployment_manager(
        &mut self,
        ns: &str,
        name: &str,
        identity: &str,
        manager: &str,
        token: &[u8],
    ) -> R<wsv1::SetWorkerDeploymentManagerResponse> {
        validate_name(name)?;
        let d = self.dep(ns, name).ok_or_else(|| self.missing_dep(ns, name))?;
        if d.st.manager_identity == manager && d.st.last_modifier_identity == identity {
            return Ok(wsv1::SetWorkerDeploymentManagerResponse {
                conflict_token: d.st.conflict_token.clone(),
                previous_manager_identity: manager.to_string(),
            });
        }
        if !token.is_empty() && token != d.st.conflict_token.as_slice() {
            return Err(failed("conflict token mismatch"));
        }
        // A token strictly after the last change's, like the routing changes.
        let now = now_ms().max(d.touched_ms + 1);
        self.touch(ns, name, now);
        let d = self.dep_mut(ns, name).expect("exists");
        let prev = std::mem::replace(&mut d.st.manager_identity, manager.to_string());
        d.st.last_modifier_identity = identity.to_string();
        d.st.conflict_token = token_at(now);
        let token = d.st.conflict_token.clone();
        self.save_dep(ns, name)?;
        Ok(wsv1::SetWorkerDeploymentManagerResponse {
            conflict_token: token,
            previous_manager_identity: prev,
        })
    }

    // ---------- routing ----------

    /// The version workflow's sync-state update, in the async mode of the Go workflows (version
    /// 2): the version takes its status from the new routing config and propagates it to its
    /// task queues. Returns the summary the deployment keeps (Go `updateVersionSummary`).
    fn sync_version(&mut self, ns: &str, name: &str, key: &str, rc: &dpb::RoutingConfig, now: i64) -> R<()> {
        let Some((_, build)) = parse_v31(key).ok().flatten() else {
            return Ok(());
        };
        let d = self.dep_mut(ns, name).expect("exists");
        let Some(v) = d.versions.get_mut(&build) else {
            return Ok(());
        };
        let rut = Some(ts_from_ms(now));
        let mut changed = false;
        let mut tq_sync = None;
        if ts_ns(&rut) != ts_ns(&v.routing_update_time) {
            let me = ext(name, &build);
            let was_active = v.current_since_time.is_some() || v.ramping_since_time.is_some();
            let is_current = rc.current_deployment_version.as_ref() == Some(&me);
            let is_ramping = rc.ramping_deployment_version.as_ref() == Some(&me);
            let status = if was_active && !is_current && !is_ramping {
                VStatus::Draining as i32
            } else if is_current {
                VStatus::Current as i32
            } else if is_ramping {
                VStatus::Ramping as i32
            } else {
                v.status
            };
            if status != VStatus::Unspecified as i32 {
                changed = v.status != status;
                v.status = status;
                v.current_since_time = None;
                v.ramping_since_time = None;
                v.ramp_percentage = 0.0;
                if status == VStatus::Current as i32 {
                    v.current_since_time = rc.current_version_changed_time;
                    v.last_current_time = rc.current_version_changed_time;
                    v.routing_update_time = rc.current_version_changed_time;
                } else if status == VStatus::Ramping as i32 {
                    v.ramping_since_time = rc.ramping_version_changed_time;
                    v.ramp_percentage = rc.ramping_version_percentage;
                    v.routing_update_time = rc.ramping_version_percentage_changed_time;
                } else if status == VStatus::Draining as i32 {
                    let mut t = rc.current_version_changed_time;
                    for c in [
                        rc.ramping_version_changed_time,
                        rc.ramping_version_percentage_changed_time,
                    ] {
                        if ts_ns(&c) > ts_ns(&t) {
                            t = c;
                        }
                    }
                    v.routing_update_time = t;
                }
            }
            if changed {
                v.revision_number += 1;
            }
            tq_sync = Some((
                version_tqs(v),
                ipb::WorkerDeploymentVersionData {
                    revision_number: v.revision_number,
                    update_time: rut,
                    deleted: false,
                    status: v.status,
                },
            ));
            let mut drain_started = false;
            if status == VStatus::Draining as i32 {
                v.last_deactivation_time = rut;
                if drainage_status(&v.drainage_info) == Drain::Unspecified as i32 {
                    v.drainage_info = Some(dpb::VersionDrainageInfo {
                        status: Drain::Draining as i32,
                        last_changed_time: rut,
                        last_checked_time: rut,
                    });
                    drain_started = true;
                }
            }
            if status == VStatus::Current as i32 || status == VStatus::Ramping as i32 {
                if v.first_activation_time.is_none() {
                    v.first_activation_time = rut;
                }
                v.drainage_info = None;
                v.last_deactivation_time = None;
            }
            if drain_started {
                self.deployments.pending_checks.push((
                    ns.to_string(),
                    name.to_string(),
                    build.clone(),
                    now + DRAINAGE_GRACE_MS,
                ));
            }
        }
        let d = self.dep_mut(ns, name).expect("exists");
        let v = d.versions.get(&build).expect("exists");
        let mut summary = version_summary(v);
        if let Some(existing) = d.st.versions.get(key) {
            if existing.create_time.is_some() {
                summary.create_time = existing.create_time;
                if existing.first_activation_time.is_some() {
                    summary.first_activation_time = existing.first_activation_time;
                }
            }
            d.st.versions.insert(key.to_string(), summary);
        }
        if let Some((tqs, vd)) = tq_sync {
            for (tq, t) in tqs {
                self.sync_tq(ns, &tq, t, name, Some(rc), Some((&build, vd)))?;
            }
        }
        self.save_version(ns, name, &build)
    }

    /// Go `setDrainageStatus` on the deployment's copy of a version summary.
    fn set_summary_drainage(&mut self, ns: &str, name: &str, key: &str, status: Drain, now: i64) {
        if let Some(s) = self.dep_mut(ns, name).and_then(|d| d.st.versions.get_mut(key)) {
            #[allow(deprecated)]
            {
                s.drainage_status = status as i32;
            }
            s.drainage_info = Some(dpb::VersionDrainageInfo {
                status: status as i32,
                last_changed_time: Some(ts_from_ms(now)),
                last_checked_time: Some(ts_from_ms(now)),
            });
        }
    }

    /// Go `IsVersionMissingTaskQueues`: whether the new version lacks a task queue of the
    /// current version that is still expected to get work there.
    fn version_missing_task_queues(&self, ns: &str, name: &str, prev: &str, new: &str) -> R<bool> {
        let d = self.dep(ns, name).expect("exists");
        let state = |s: &str| {
            parse_v31(s)
                .ok()
                .flatten()
                .and_then(|(_, b)| d.versions.get(&b))
                .ok_or_else(|| failed(format!("Version {s} not found in deployment")))
        };
        let prev_v = state(prev)?;
        let new_tqs: HashSet<(String, i32)> = version_tqs(state(new)?).into_iter().collect();
        for (tq, t) in version_tqs(prev_v) {
            if new_tqs.contains(&(tq.clone(), t)) {
                continue;
            }
            // Moved to another deployment's current version: not expected here.
            let info = self.tq_routing(ns, &tq, t);
            if ext_to_v31(&info.current) != prev {
                continue;
            }
            if self.version_backlogged(ns, &tq, t, prev) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether a version's queue for this task queue has a backlog or tasks being added. Tasks
    /// aren't routed to versioned queues yet, so they never do.
    fn version_backlogged(&self, _ns: &str, _tq: &str, _t: i32, _version: &str) -> bool {
        false
    }

    #[allow(clippy::too_many_arguments, deprecated)]
    pub fn set_worker_deployment_current_version(
        &mut self,
        ns: &str,
        name: &str,
        version: &str,
        identity: &str,
        ignore_missing: bool,
        token: &[u8],
        allow_no_pollers: bool,
    ) -> R<(String, Vec<u8>)> {
        let obj = parse_v31(version).map_err(|e| invalid(format!("invalid version string: {e}")))?;
        if let Some((dn, _)) = &obj
            && dn != name
        {
            return Err(invalid(format!(
                "invalid version string '{version}' does not match deployment name '{name}'"
            )));
        }
        validate_name(name)?;
        let build = obj.as_ref().map(|(_, b)| b.clone()).unwrap_or_default();
        let now = now_ms();
        if allow_no_pollers {
            if !build.is_empty() {
                validate_build(&build)?;
            }
            self.ensure_dep(ns, name, &new_id(), now)?;
        } else if self.dep(ns, name).is_none() {
            return Err(deployment_not_found(name));
        }
        // The deployment workflow's validator.
        let d = self.dep(ns, name).expect("exists");
        // Change times strictly after the last change (Go's are microseconds apart; a version
        // takes a sync with its last routing time as no change).
        let now = now.max(d.touched_ms + 1);
        let current = rc_current(&d.st);
        if current == version && d.st.last_modifier_identity == identity {
            return Ok((version.to_string(), d.st.conflict_token.clone()));
        }
        if !token.is_empty() && token != d.st.conflict_token.as_slice() {
            return Err(failed("conflict token mismatch"));
        }
        let known = d.st.versions.contains_key(version);
        if !known && version != UNVERSIONED && !allow_no_pollers {
            return Err(version_not_found(name, &build));
        }
        if !d.st.manager_identity.is_empty() && d.st.manager_identity != identity {
            return Err(manager_mismatch(&d.st.manager_identity, identity));
        }
        // The update handler.
        let prev = current;
        let ramping = rc_ramping(&d.st);
        self.touch(ns, name, now);
        if !known && version != UNVERSIONED {
            if let Err(msg) = self.add_version(ns, name, version, now) {
                self.save_dep(ns, name)?;
                return Err(Status::internal(msg));
            }
            self.start_version(ns, name, &build, "", VStatus::Created, now);
            self.save_version(ns, name, &build)?;
        }
        if !ignore_missing
            && prev != UNVERSIONED
            && version != UNVERSIONED
            && self.version_missing_task_queues(ns, name, &prev, version)?
        {
            self.save_dep(ns, name)?;
            return Err(failed(format!(
                "proposed current version '{}' is missing active task queues from the current version; these would become unversioned if it is set as the current version",
                v32(name, &build)
            )));
        }
        if prev != version {
            let old = self
                .dep(ns, name)
                .expect("exists")
                .st
                .routing_config
                .clone()
                .unwrap_or_default();
            let t = Some(ts_from_ms(now));
            let mut rc = dpb::RoutingConfig {
                current_deployment_version: ext_from_v31(version),
                current_version: version.to_string(),
                ramping_deployment_version: old
                    .ramping_deployment_version
                    .clone()
                    .or_else(|| ext_from_v31(&old.ramping_version)),
                ramping_version: old.ramping_version.clone(),
                ramping_version_percentage: old.ramping_version_percentage,
                current_version_changed_time: t,
                ramping_version_changed_time: old.ramping_version_changed_time,
                ramping_version_percentage_changed_time: old.ramping_version_percentage_changed_time,
                revision_number: old.revision_number + 1,
            };
            if version == ramping {
                rc.ramping_version = String::new();
                rc.ramping_deployment_version = None;
                rc.ramping_version_percentage = 0.0;
                rc.ramping_version_changed_time = t;
                rc.ramping_version_percentage_changed_time = t;
            }
            if !unversioned_or_empty(version) {
                self.sync_version(ns, name, version, &rc, now)?;
                self.set_summary_drainage(ns, name, version, Drain::Unspecified, now);
            }
            if !unversioned_or_empty(&prev) {
                self.sync_version(ns, name, &prev, &rc, now)?;
            }
            self.dep_mut(ns, name).expect("exists").st.routing_config = Some(rc);
        }
        let d = self.dep_mut(ns, name).expect("exists");
        d.st.conflict_token = token_at(now);
        d.st.last_modifier_identity = identity.to_string();
        let token = d.st.conflict_token.clone();
        self.save_dep(ns, name)?;
        Ok((prev, token))
    }

    #[allow(clippy::too_many_arguments, deprecated)]
    pub fn set_worker_deployment_ramping_version(
        &mut self,
        ns: &str,
        name: &str,
        version: &str,
        pct: f32,
        identity: &str,
        ignore_missing: bool,
        token: &[u8],
        allow_no_pollers: bool,
    ) -> R<(String, f32, Vec<u8>)> {
        let mut obj = None;
        if !version.is_empty() {
            obj = parse_v31(version).map_err(|e| invalid(format!("invalid version string: {e}")))?;
            if let Some((dn, _)) = &obj
                && dn != name
            {
                return Err(invalid(format!(
                    "invalid version string '{version}' does not match deployment name '{name}'"
                )));
            }
        }
        validate_name(name)?;
        let build = obj.as_ref().map(|(_, b)| b.clone()).unwrap_or_default();
        let now = now_ms();
        if allow_no_pollers {
            if !build.is_empty() {
                validate_build(&build)?;
            }
            self.ensure_dep(ns, name, &new_id(), now)?;
        } else if self.dep(ns, name).is_none() {
            return Err(deployment_not_found(name));
        }
        // The deployment workflow's validator.
        let d = self.dep(ns, name).expect("exists");
        // Change times strictly after the last change (Go's are microseconds apart; a version
        // takes a sync with its last routing time as no change).
        let now = now.max(d.touched_ms + 1);
        let old = d.st.routing_config.clone().unwrap_or_default();
        if version == old.ramping_version
            && pct == old.ramping_version_percentage
            && identity == d.st.last_modifier_identity
        {
            return Ok((version.to_string(), pct, d.st.conflict_token.clone()));
        }
        if !token.is_empty() && token != d.st.conflict_token.as_slice() {
            return Err(failed("conflict token mismatch"));
        }
        if version == old.current_version && !(version == UNVERSIONED && pct == 0.0) {
            return Err(failed(format!(
                "requested ramping version {version} is already current"
            )));
        }
        let known = d.st.versions.contains_key(version);
        if !known && !unversioned_or_empty(version) && !allow_no_pollers {
            return Err(version_not_found(name, &build));
        }
        if !d.st.manager_identity.is_empty() && d.st.manager_identity != identity {
            return Err(manager_mismatch(&d.st.manager_identity, identity));
        }
        // The update handler.
        let prev = old.ramping_version.clone();
        let prev_pct = old.ramping_version_percentage;
        let current = old.current_version.clone();
        self.touch(ns, name, now);
        if !known && !unversioned_or_empty(version) {
            if let Err(msg) = self.add_version(ns, name, version, now) {
                self.save_dep(ns, name)?;
                return Err(Status::internal(msg));
            }
            self.start_version(ns, name, &build, "", VStatus::Created, now);
            self.save_version(ns, name, &build)?;
        }
        if prev != version || prev_pct != pct {
            let t = Some(ts_from_ms(now));
            let ramp_changed = if version.is_empty() {
                t
            } else if prev == version {
                old.ramping_version_changed_time
            } else {
                t
            };
            let rc = dpb::RoutingConfig {
                current_deployment_version: old
                    .current_deployment_version
                    .clone()
                    .or_else(|| ext_from_v31(&old.current_version)),
                current_version: old.current_version.clone(),
                ramping_deployment_version: ext_from_v31(version),
                ramping_version: version.to_string(),
                ramping_version_percentage: pct,
                current_version_changed_time: old.current_version_changed_time,
                ramping_version_changed_time: ramp_changed,
                ramping_version_percentage_changed_time: t,
                revision_number: old.revision_number + 1,
            };
            if version.is_empty() {
                // Unset the ramp.
                if !unversioned_or_empty(&prev) {
                    self.sync_version(ns, name, &prev, &rc, now)?;
                } else {
                    // An unversioned ramp reached the task queues through the current version.
                    self.sync_version(ns, name, &current, &rc, now)?;
                }
                self.set_summary_drainage(ns, name, &prev, Drain::Draining, now);
            } else {
                if prev != version
                    && !ignore_missing
                    && current != UNVERSIONED
                    && version != UNVERSIONED
                    && self.version_missing_task_queues(ns, name, &current, version)?
                {
                    self.save_dep(ns, name)?;
                    return Err(failed(format!(
                        "proposed ramping version '{}' is missing active task queues from the current version; these would become unversioned if it is set as the ramping version",
                        v32(name, &build)
                    )));
                }
                if !unversioned_or_empty(version) {
                    self.sync_version(ns, name, version, &rc, now)?;
                } else {
                    self.sync_version(ns, name, &current, &rc, now)?;
                }
                if !prev.is_empty() && prev != version && !unversioned_or_empty(&prev) {
                    self.sync_version(ns, name, &prev, &rc, now)?;
                }
            }
            self.dep_mut(ns, name).expect("exists").st.routing_config = Some(rc);
        }
        let d = self.dep_mut(ns, name).expect("exists");
        d.st.conflict_token = token_at(now);
        d.st.last_modifier_identity = identity.to_string();
        let token = d.st.conflict_token.clone();
        self.save_dep(ns, name)?;
        Ok((prev, prev_pct, token))
    }

    // ---------- versions ----------

    pub fn update_worker_deployment_version_metadata(
        &mut self,
        ns: &str,
        name: &str,
        build: &str,
        upsert: HashMap<String, common::Payload>,
        remove: Vec<String>,
        identity: &str,
    ) -> R<Option<dpb::VersionMetadata>> {
        let closed = (ns.to_string(), name.to_string(), build.to_string());
        let exists = self.dep(ns, name).is_some_and(|d| d.versions.contains_key(build));
        if !exists && self.deployments.closed_versions.contains_key(&closed) {
            return Err(completed());
        }
        let Some(v) = self.dep_mut(ns, name).and_then(|d| d.versions.get_mut(build)) else {
            return Err(wf_not_found(&format!("{VERSION_WF_PREFIX}{name}:{build}"), ""));
        };
        if !upsert.is_empty() {
            let m = v.metadata.get_or_insert_with(Default::default);
            m.entries.extend(upsert);
        }
        if let Some(m) = v.metadata.as_mut() {
            for k in &remove {
                m.entries.remove(k);
            }
        }
        v.last_modifier_identity = identity.to_string();
        let out = v.metadata.clone();
        self.save_version(ns, name, build)?;
        Ok(out)
    }

    pub fn update_worker_deployment_version_compute_config(&mut self, ns: &str, name: &str, build: &str) -> R<()> {
        if self.dep(ns, name).and_then(|d| d.versions.get(build)).is_none() {
            return Err(version_not_found(name, build));
        }
        Err(failed(format!("worker controller is disabled in namespace {ns}")))
    }

    // ---------- reads ----------

    pub fn describe_worker_deployment(&self, ns: &str, name: &str) -> R<wsv1::DescribeWorkerDeploymentResponse> {
        validate_name(name)?;
        let d = self.dep(ns, name).ok_or_else(|| deployment_not_found(name))?;
        let mut summaries: Vec<_> = sorted_summaries(&d.st).into_iter().rev().collect();
        summaries.sort_by_key(|s| std::cmp::Reverse(ts_ns(&s.create_time)));
        let state = if d.st.propagating_revisions.is_empty() {
            enums::RoutingConfigUpdateState::Completed
        } else {
            enums::RoutingConfigUpdateState::InProgress
        };
        Ok(wsv1::DescribeWorkerDeploymentResponse {
            conflict_token: d.st.conflict_token.clone(),
            worker_deployment_info: Some(dpb::WorkerDeploymentInfo {
                name: name.to_string(),
                version_summaries: summaries.into_iter().map(|s| api_summary(s, true)).collect(),
                create_time: d.st.create_time,
                routing_config: d.st.routing_config.clone(),
                last_modifier_identity: d.st.last_modifier_identity.clone(),
                manager_identity: d.st.manager_identity.clone(),
                routing_config_update_state: state as i32,
            }),
        })
    }

    pub fn describe_worker_deployment_version(
        &self,
        ns: &str,
        version: &str,
        report_stats: bool,
    ) -> R<wsv1::DescribeWorkerDeploymentVersionResponse> {
        let (name, build) = match parse_v31(version) {
            Ok(v) => v.unwrap_or_default(),
            Err(_) => {
                return Err(invalid(format!(
                    "invalid version string {}, expected format is \"<deployment_name>.<build_id>\"",
                    go_quote(version)
                )));
            }
        };
        validate_name(&name)?;
        validate_build(&build)?;
        let v = self
            .dep(ns, &name)
            .and_then(|d| d.versions.get(&build))
            .ok_or_else(|| not_found("Worker Deployment Version not found"))?;
        let tqs = version_tqs(v);
        let zero = taskqueue::TaskQueueStats {
            approximate_backlog_age: Some(Default::default()),
            ..Default::default()
        };
        let vtqs: Vec<_> = tqs
            .iter()
            .map(
                |(n, t)| wsv1::describe_worker_deployment_version_response::VersionTaskQueue {
                    name: n.clone(),
                    r#type: *t,
                    stats: report_stats.then_some(zero),
                    stats_by_priority_key: if report_stats {
                        HashMap::from([(DEFAULT_PRIORITY_KEY, zero)])
                    } else {
                        HashMap::new()
                    },
                },
            )
            .collect();
        let drainage = v.drainage_info.filter(|d| d.status != Drain::Unspecified as i32);
        #[allow(deprecated)]
        let info = dpb::WorkerDeploymentVersionInfo {
            version: v31(&name, &build),
            deployment_version: Some(ext(&name, &build)),
            status: v.status,
            create_time: v.create_time,
            routing_changed_time: v.routing_update_time,
            current_since_time: v.current_since_time,
            ramping_since_time: v.ramping_since_time,
            ramp_percentage: v.ramp_percentage,
            task_queue_infos: tqs
                .iter()
                .map(|(n, t)| dpb::worker_deployment_version_info::VersionTaskQueueInfo {
                    name: n.clone(),
                    r#type: *t,
                })
                .collect(),
            drainage_info: drainage,
            metadata: v.metadata.clone(),
            last_modifier_identity: v.last_modifier_identity.clone(),
            ..Default::default()
        };
        Ok(wsv1::DescribeWorkerDeploymentVersionResponse {
            worker_deployment_version_info: Some(info),
            version_task_queues: vtqs,
        })
    }

    pub fn list_worker_deployments(
        &self,
        ns: &str,
        page_size: i32,
        token: &[u8],
    ) -> R<wsv1::ListWorkerDeploymentsResponse> {
        let size = if page_size <= 0 || page_size > MAX_PAGE_SIZE {
            MAX_PAGE_SIZE
        } else {
            page_size
        } as usize;
        let after: Option<(i64, String)> = if token.is_empty() {
            None
        } else {
            let t: crate::store::PageToken = serde_json::from_slice(token).map_err(|e| json_error(token, e))?;
            Some((t.start_time.parse().unwrap_or(0), t.run_id))
        };
        let mut all: Vec<(&String, &Dep)> = self
            .deployments
            .deps
            .iter()
            .filter(|((n, _), _)| n == ns)
            .map(|((_, name), d)| (name, d))
            .collect();
        all.sort_by(|a, b| b.1.touched_ms.cmp(&a.1.touched_ms).then_with(|| b.0.cmp(a.0)));
        let page: Vec<_> = all
            .into_iter()
            .filter(|(name, d)| match &after {
                None => true,
                Some((t, n)) => (d.touched_ms, (*name).clone()) < (*t, n.clone()),
            })
            .take(size)
            .collect();
        let next = match page.last() {
            Some((name, d)) if page.len() == size => serde_json::to_vec(&crate::store::PageToken {
                close_time: String::new(),
                start_time: d.touched_ms.to_string(),
                run_id: (*name).clone(),
                query_time: 0,
            })
            .unwrap_or_default(),
            _ => vec![],
        };
        let summaries = page
            .into_iter()
            .map(|(name, d)| {
                let sorted = sorted_summaries(&d.st);
                let pick = |k: String| d.st.versions.get(&k).map(|s| api_summary(s, false));
                wsv1::list_worker_deployments_response::WorkerDeploymentSummary {
                    name: name.clone(),
                    create_time: d.st.create_time,
                    routing_config: d.st.routing_config.clone(),
                    latest_version_summary: sorted.last().map(|s| api_summary(s, false)),
                    current_version_summary: pick(rc_current(&d.st)),
                    ramping_version_summary: pick(rc_ramping(&d.st)),
                }
            })
            .collect();
        Ok(wsv1::ListWorkerDeploymentsResponse {
            next_page_token: next,
            worker_deployments: summaries,
        })
    }

    /// Where a task queue (per type) sends new work, from the deployment data it has seen: what
    /// versioned routing reads. `tq` is the task queue family name (a sticky queue's normal
    /// name; see [`routing_name`]). Cached per queue, recomputed when its data changes.
    pub fn tq_routing(&self, ns: &str, tq: &str, t: i32) -> TqRouting {
        self.deployments
            .routing
            .get(&(ns.to_string(), tq.to_string(), t))
            .cloned()
            .unwrap_or_default()
    }

    /// What a task queue (per type) knows of a version: its status, revision and whether it is
    /// deleted (Go: the queue's user data, which decides pinned and draining routing). None when
    /// the queue isn't in the version.
    #[allow(dead_code)]
    pub fn tq_version(
        &self,
        ns: &str,
        tq: &str,
        t: i32,
        deployment: &str,
        build: &str,
    ) -> Option<&ipb::WorkerDeploymentVersionData> {
        self.deployments
            .tqs
            .get(&(ns.to_string(), tq.to_string(), t))?
            .deployments
            .get(deployment)?
            .versions
            .get(build)
    }

    fn refresh_routing(&mut self, ns: &str, tq: &str, t: i32) {
        let k = (ns.to_string(), tq.to_string(), t);
        match self.deployments.tqs.get(&k) {
            Some(d) => {
                let r = calc_routing(Some(d)).0;
                self.deployments.routing.insert(k, r);
            }
            None => {
                self.deployments.routing.remove(&k);
            }
        }
    }

    /// A version's status (for versioned routing).
    #[allow(dead_code)]
    pub fn version_status(&self, ns: &str, name: &str, build: &str) -> Option<VStatus> {
        self.dep(ns, name)
            .and_then(|d| d.versions.get(build))
            .and_then(|v| VStatus::try_from(v.status).ok())
    }

    /// `DescribeTaskQueue`'s versioning info for a normal queue (Go matching).
    #[allow(deprecated)]
    /// `zero` is Go's zero time, which a queue without deployment data reports.
    pub fn task_queue_versioning_info(
        &self,
        ns: &str,
        tq: &str,
        kind: Option<QKind>,
        zero: prost_types::Timestamp,
    ) -> taskqueue::TaskQueueVersioningInfo {
        let key = kind.map(|k| (ns.to_string(), tq.to_string(), qtype(k)));
        let cached = key.as_ref().and_then(|k| self.deployments.routing.get(k));
        let has_data = cached.is_some();
        let r = cached.cloned().unwrap_or_default();
        let mut info = taskqueue::TaskQueueVersioningInfo {
            current_version: ext_to_v31(&r.current),
            current_deployment_version: r.current.clone(),
            update_time: if has_data { r.current_update_time } else { Some(zero) },
            ..Default::default()
        };
        if r.is_ramping {
            info.ramping_version_percentage = r.ramp_percentage;
            info.ramping_version = ext_to_v31(&r.ramping);
            info.ramping_deployment_version = r.ramping.clone();
            if ts_ns(&info.update_time) < ts_ns(&r.ramping_update_time) {
                info.update_time = r.ramping_update_time;
            }
        }
        info
    }

    // ---------- drainage ----------

    fn drainage_due(&self, v: &ipb::VersionLocalState) -> i64 {
        let d = v.drainage_info.unwrap_or_default();
        let interval = if ts_ns(&d.last_checked_time) == ts_ns(&d.last_changed_time) {
            DRAINAGE_GRACE_MS
        } else {
            DRAINAGE_REFRESH_MS
        };
        ts_ms(&d.last_checked_time) + interval
    }

    /// Apply a drainage check (Go `refreshDrainageInfo`): `open_pinned` is how many running
    /// workflows are pinned to the version.
    fn apply_drainage_check(&mut self, ns: &str, name: &str, build: &str, open_pinned: i64) -> R<()> {
        let now = now_ms();
        let Some(v) = self.dep(ns, name).and_then(|d| d.versions.get(build)) else {
            return Ok(());
        };
        if drainage_status(&v.drainage_info) != Drain::Draining as i32 {
            return Ok(());
        }
        let due = self.drainage_due(v);
        if now < due {
            self.deployments
                .pending_checks
                .push((ns.to_string(), name.to_string(), build.to_string(), due));
            return Ok(());
        }
        let status = if open_pinned == 0 {
            Drain::Drained
        } else {
            Drain::Draining
        };
        let t = Some(ts_from_ms(now));
        let d = self.dep_mut(ns, name).expect("exists");
        let v = d.versions.get_mut(build).expect("exists");
        let info = v.drainage_info.get_or_insert_with(Default::default);
        info.last_checked_time = t;
        let mut tq_sync = None;
        if info.status != status as i32 {
            info.status = status as i32;
            info.last_changed_time = t;
            v.status = if status == Drain::Drained {
                VStatus::Drained as i32
            } else {
                VStatus::Draining as i32
            };
            v.revision_number += 1;
            tq_sync = Some((
                version_tqs(v),
                ipb::WorkerDeploymentVersionData {
                    revision_number: v.revision_number,
                    update_time: t,
                    deleted: false,
                    status: v.status,
                },
            ));
        }
        // The version tells the deployment its whole summary.
        let key = v31(name, build);
        let mut summary = version_summary(v);
        if let Some(existing) = d.st.versions.get(&key) {
            summary.create_request_id = existing.create_request_id.clone();
            d.st.versions.insert(key, summary);
        }
        if status == Drain::Draining {
            self.deployments.pending_checks.push((
                ns.to_string(),
                name.to_string(),
                build.to_string(),
                now + DRAINAGE_REFRESH_MS,
            ));
        }
        if let Some((tqs, vd)) = tq_sync {
            for (tq, t) in tqs {
                self.sync_tq(ns, &tq, t, name, None, Some((build, vd)))?;
            }
        }
        self.touch(ns, name, now);
        self.save_version(ns, name, build)?;
        self.save_dep(ns, name)
    }
}

fn json_error(b: &[u8], e: serde_json::Error) -> Status {
    let first = b.iter().find(|c| !c.is_ascii_whitespace());
    match first {
        Some(c) if !matches!(c, b'{' | b'[' | b'"' | b'-' | b'0'..=b'9' | b't' | b'f' | b'n') => Status::unknown(
            format!("invalid character '{}' looking for beginning of value", *c as char),
        ),
        _ => Status::unknown(e.to_string()),
    }
}

// ---------------- running ----------------

/// Run a deployment change under the engine lock, then arm the drainage checks it asked for.
pub fn run<T>(engine: &Arc<Engine>, f: impl FnOnce(&mut Inner) -> R<T>) -> R<T> {
    let r = engine.op(|i| {
        i.sweep(now_ms());
        f(i)
    });
    // A failed save leaves its rows queued: put the state back as saved.
    engine.lock().restore_unsaved_deployments();
    arm_checks(engine);
    r
}

/// Arm drainage checks for versions that started draining (and, at startup, those that were).
pub fn arm_checks(engine: &Arc<Engine>) {
    let pending: Vec<_> = {
        let mut g = engine.lock();
        let p = std::mem::take(&mut g.deployments.pending_checks);
        p.into_iter()
            .filter(|(ns, d, b, _)| g.deployments.scheduled.insert((ns.clone(), d.clone(), b.clone())))
            .collect()
    };
    for (ns, dep, build, due) in pending {
        let engine = Arc::clone(engine);
        tokio::spawn(async move {
            let wait = (due - now_ms()).max(0);
            tokio::time::sleep(std_dur(wait)).await;
            engine
                .lock()
                .deployments
                .scheduled
                .remove(&(ns.clone(), dep.clone(), build.clone()));
            let query = format!(
                "TemporalWorkerDeploymentVersion = '{}' AND TemporalWorkflowVersioningBehavior = 'Pinned' AND ExecutionStatus = 'Running'",
                v32(&dep, &build).replace('\'', "\\'")
            );
            let open = match engine.count_runs(&ns, &query) {
                Ok(r) => r.count,
                Err(e) => {
                    tracing::warn!("drainage check for {dep}:{build} failed: {e}");
                    // Try again after the refresh interval, like the Go workflow's next run.
                    engine
                        .lock()
                        .deployments
                        .pending_checks
                        .push((ns, dep, build, now_ms() + DRAINAGE_REFRESH_MS));
                    arm_checks(&engine);
                    return;
                }
            };
            if let Err(e) = run(&engine, |i| i.apply_drainage_check(&ns, &dep, &build, open)) {
                tracing::warn!("drainage check for {dep}:{build} failed: {e}");
            }
        });
    }
}

/// Resume drainage checks after a restart.
pub fn resume(engine: &Arc<Engine>) {
    arm_checks(engine);
}

// ---------------- polls ----------------

/// The name a task queue's deployment data is kept under: its family name (a partition's base
/// name; a sticky queue's normal name).
pub fn routing_name(tq: &taskqueue::TaskQueue) -> String {
    if tq.kind == enums::TaskQueueKind::Sticky as i32 {
        return tq.normal_name.clone();
    }
    super::matching::partition_from_proto(tq, enums::TaskQueueType::Workflow as i32)
        .map(|p| p.base)
        .unwrap_or_else(|_| tq.name.clone())
}

/// The frontend's checks of a poll's deployment options (Go `validateVersioningInfo` for the
/// options; the build id capability checks belong to the older versioning).
pub fn validate_poll(tq: &Option<taskqueue::TaskQueue>, opts: &Option<dpb::WorkerDeploymentOptions>) -> R<()> {
    let sticky = tq
        .as_ref()
        .is_some_and(|t| t.kind == enums::TaskQueueKind::Sticky as i32 && t.normal_name.is_empty());
    if sticky && opts.is_some() {
        return Err(invalid(
            "NormalName must be set on sticky queue when UseVersioning is true or DeploymentOptions are set.",
        ));
    }
    let Some(o) = opts else { return Ok(()) };
    if o.worker_versioning_mode != enums::WorkerVersioningMode::Versioned as i32 {
        return Ok(());
    }
    if o.deployment_name.is_empty() || o.build_id.is_empty() {
        return Err(invalid("Deployment name and build id must be set together."));
    }
    validate_name(&o.deployment_name)?;
    validate_build(&o.build_id)
}

/// The version a poller works for (Go `DeploymentFromCapabilities`): versioned deployment
/// options, or the pre-release capabilities with a deployment series.
pub fn poller_version(
    caps: &Option<common::WorkerVersionCapabilities>,
    opts: &Option<dpb::WorkerDeploymentOptions>,
) -> R<Option<(String, String)>> {
    if let Some(o) = opts
        && o.worker_versioning_mode == enums::WorkerVersioningMode::Versioned as i32
    {
        if o.deployment_name.is_empty() {
            return Err(invalid("versioned worker must have deployment name"));
        }
        if o.build_id.is_empty() {
            return Err(invalid("versioned worker must have build id"));
        }
        if o.deployment_name.contains(':') || o.deployment_name.contains('.') {
            return Err(invalid("deployment name cannot contain ':' or '.'"));
        }
        return Ok(Some((o.deployment_name.clone(), o.build_id.clone())));
    }
    #[allow(deprecated)]
    if let Some(c) = caps
        && c.use_versioning
        && !c.deployment_series_name.is_empty()
        && !c.build_id.is_empty()
    {
        return Ok(Some((c.deployment_series_name.clone(), c.build_id.clone())));
    }
    Ok(None)
}

/// Register a poller's version on the queue it polls before the poll waits for work, as the
/// Go matching service does. A failed registration holds the poll for Go's back-off (within its
/// deadline) before failing it.
#[allow(clippy::too_many_arguments)]
pub async fn register_poll(
    engine: &Arc<Engine>,
    ns: &str,
    tq: &Option<taskqueue::TaskQueue>,
    kind: QKind,
    caps: &Option<common::WorkerVersionCapabilities>,
    opts: &Option<dpb::WorkerDeploymentOptions>,
    identity: &str,
    timeout_ms: i64,
) -> R<()> {
    let Some(tq) = tq else { return Ok(()) };
    if tq.kind == enums::TaskQueueKind::Sticky as i32 {
        return Ok(());
    }
    let Some((name, build)) = poller_version(caps, opts)? else {
        return Ok(());
    };
    let t = qtype(kind);
    // Go registers the task queue family, whichever partition the poll landed on.
    let family = routing_name(tq);
    {
        let mut g = engine.lock();
        if !g.needs_registration(ns, &family, t, &name, &build) {
            g.note_version_poller(ns, &family, t, &name, &build, identity);
            return Ok(());
        }
    }
    let res = run(engine, |i| {
        i.register_worker(ns, &family, t, &name, &build)?;
        i.note_version_poller(ns, &family, t, &name, &build, identity);
        Ok(())
    });
    if let Err(e) = res {
        let e = if e.code() == tonic::Code::ResourceExhausted {
            e
        } else {
            tracing::warn!("registering version {name}:{build} failed: {e}");
            Status::unavailable(
                "task queue is not ready to process polls from this deployment version, try again shortly",
            )
        };
        tokio::time::sleep(std_dur(REGISTER_ERROR_BACKOFF_MS.min(timeout_ms))).await;
        return Err(e);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_version_strings_like_go() {
        assert_eq!(parse_v31(UNVERSIONED), Ok(None));
        assert_eq!(parse_v31("a.b"), Ok(Some(("a".into(), "b".into()))));
        assert_eq!(parse_v31("a:b.c"), Ok(Some(("a".into(), "b.c".into()))));
        assert_eq!(parse_v31("a.b:c"), Ok(Some(("a".into(), "b:c".into()))));
        assert!(parse_v31("a:b").unwrap_err().contains("build id is empty"));
        assert!(parse_v31("ab").unwrap_err().contains("expected delimiter"));
        assert!(parse_v31(".b").unwrap_err().contains("deployment name is empty"));
        assert!(parse_v31("a.").unwrap_err().contains("build id is empty"));
    }

    #[test]
    fn conflict_tokens_are_go_binary_times() {
        // 2026-11-29T09:50:48.870Z, as Go's time.MarshalBinary writes it in UTC.
        let t = token_at(1_796_032_248_870);
        assert_eq!(t.len(), 15);
        assert_eq!(t[0], 1);
        assert_eq!(&t[13..], &[0xff, 0xff]);
    }

    #[test]
    fn validates_fields_like_go() {
        assert!(validate_name("").unwrap_err().message().contains("cannot be empty"));
        assert!(validate_name("a.b").unwrap_err().message().contains("'.'"));
        assert!(validate_name("a:b").unwrap_err().message().contains("':'"));
        assert!(
            validate_build("__x")
                .unwrap_err()
                .message()
                .contains("cannot start with '__'")
        );
        assert!(validate_build(&"x".repeat(108)).is_ok());
        assert!(validate_build(&"x".repeat(109)).is_err());
    }

    #[test]
    fn deployments_survive_restart() {
        use crate::store::Store;
        let path = std::env::temp_dir()
            .join(format!("rustify-deployments-{}", uuid::Uuid::new_v4()))
            .to_string_lossy()
            .to_string();
        let wf = enums::TaskQueueType::Workflow as i32;
        let snapshot = |e: &Engine| {
            let i = e.lock();
            let d = i.describe_worker_deployment("default", "d").unwrap();
            let v1 = i.describe_worker_deployment_version("default", "d.b1", false).unwrap();
            let v2 = i.describe_worker_deployment_version("default", "d.b2", false).unwrap();
            let tq = i.task_queue_versioning_info("default", "q", Some(QKind::Workflow), Default::default());
            let gone = i
                .describe_worker_deployment("default", "gone")
                .unwrap_err()
                .message()
                .to_string();
            (d, v1, v2, tq, gone)
        };
        let before = {
            let e = Engine::open(Store::open(&path).unwrap()).unwrap();
            e.op(|i| {
                i.register_worker("default", "q", wf, "d", "b1")?;
                i.register_worker("default", "q", wf, "d", "b2")?;
                i.set_worker_deployment_current_version("default", "d", "d.b1", "op", false, &[], false)?;
                i.set_worker_deployment_ramping_version("default", "d", "d.b2", 25.0, "op", false, &[], false)?;
                i.set_worker_deployment_manager("default", "d", "op", "op", &[])?;
                let p = common::Payload {
                    data: b"v".to_vec(),
                    ..Default::default()
                };
                i.update_worker_deployment_version_metadata(
                    "default",
                    "d",
                    "b1",
                    HashMap::from([("k".to_string(), p)]),
                    vec![],
                    "meta",
                )?;
                i.create_worker_deployment("default", "gone", "op", "r")?;
                i.delete_worker_deployment("default", "gone")
            })
            .unwrap();
            snapshot(&e)
        };
        let e = Engine::open(Store::open(&path).unwrap()).unwrap();
        let after = snapshot(&e);
        assert_eq!(after, before);
        assert_eq!(after.3.current_deployment_version, Some(ext("d", "b1")));
        assert_eq!(after.3.ramping_version_percentage, 25.0);
        // A deleted deployment stays closed: updates to it see a completed workflow.
        let err = e
            .op(|i| i.set_worker_deployment_manager("default", "gone", "x", "x", &[]))
            .unwrap_err();
        assert_eq!(err.message(), "workflow execution already completed");
        // Registered task queues aren't registered again.
        assert!(!e.lock().needs_registration("default", "q", wf, "d", "b1"));
    }

    fn temp_db() -> String {
        std::env::temp_dir()
            .join(format!("rustify-deployments-{}", uuid::Uuid::new_v4()))
            .to_string_lossy()
            .to_string()
    }

    const WF: i32 = enums::TaskQueueType::Workflow as i32;

    #[test]
    fn a_failed_save_leaves_memory_as_saved() {
        use crate::store::Store;
        let path = temp_db();
        let e = Engine::open(Store::open(&path).unwrap()).unwrap();
        run(&e, |i| i.register_worker("default", "q", WF, "d", "b1")).unwrap();
        // Make the next write of a task queue row fail, mid-transaction.
        let other = rusqlite::Connection::open(&path).unwrap();
        other.execute_batch("DROP TABLE worker_deployment_task_queues").unwrap();
        let err = run(&e, |i| i.register_worker("default", "q2", WF, "d2", "b1"));
        assert!(err.is_err());
        {
            let i = e.lock();
            // Nothing of the failed change stays: not the new deployment, not the queue.
            assert!(i.describe_worker_deployment("default", "d2").is_err());
            assert!(i.needs_registration("default", "q2", WF, "d2", "b1"));
            assert!(!i.needs_registration("default", "q", WF, "d", "b1"));
        }
        other
            .execute_batch(
                "CREATE TABLE worker_deployment_task_queues (namespace TEXT NOT NULL, task_queue TEXT NOT NULL,
                 task_type INTEGER NOT NULL, data BLOB NOT NULL, PRIMARY KEY (namespace, task_queue, task_type))",
            )
            .unwrap();
        run(&e, |i| i.register_worker("default", "q2", WF, "d2", "b1")).unwrap();
        drop(e);
        let e = Engine::open(Store::open(&path).unwrap()).unwrap();
        let i = e.lock();
        assert!(i.describe_worker_deployment("default", "d2").is_ok());
        assert!(!i.needs_registration("default", "q2", WF, "d2", "b1"));
        // The first queue's row was lost with the table: the version is registered again.
        assert!(i.needs_registration("default", "q", WF, "d", "b1"));
    }

    #[test]
    fn orphan_rows_are_dropped_on_load() {
        use crate::store::Store;
        let path = temp_db();
        {
            let e = Engine::open(Store::open(&path).unwrap()).unwrap();
            run(&e, |i| i.register_worker("default", "q", WF, "d", "b1")).unwrap();
        }
        // The deployment row is gone (as after a crash between separate writes).
        let other = rusqlite::Connection::open(&path).unwrap();
        other.execute_batch("DELETE FROM worker_deployments").unwrap();
        let e = Engine::open(Store::open(&path).unwrap()).unwrap();
        assert!(e.lock().needs_registration("default", "q", WF, "d", "b1"));
        run(&e, |i| i.register_worker("default", "q", WF, "d", "b1")).unwrap();
        assert!(e.lock().describe_worker_deployment("default", "d").is_ok());
        let left: i64 = other
            .query_row("SELECT count(*) FROM worker_deployment_versions", [], |r| r.get(0))
            .unwrap();
        assert_eq!(left, 1);
    }

    #[test]
    fn a_deployment_started_by_a_refused_update_is_saved() {
        use crate::store::Store;
        let path = temp_db();
        {
            let e = Engine::open(Store::open(&path).unwrap()).unwrap();
            let err = run(&e, |i| {
                i.set_worker_deployment_current_version("default", "d", UNVERSIONED, "op", false, b"stale", true)
            })
            .unwrap_err();
            assert_eq!(err.message(), "conflict token mismatch");
        }
        let e = Engine::open(Store::open(&path).unwrap()).unwrap();
        assert!(e.lock().describe_worker_deployment("default", "d").is_ok());
    }

    #[tokio::test]
    async fn tokens_never_repeat() {
        let e = Engine::open(crate::store::Store::open(":memory:").unwrap()).unwrap();
        run(&e, |i| {
            i.create_worker_deployment("default", "d", "op", "r").map(|_| ())
        })
        .unwrap();
        let mut seen = HashSet::new();
        for n in 0..20 {
            let (_, t1) = run(&e, |i| {
                let b = if n % 2 == 0 { "d.b" } else { UNVERSIONED };
                i.set_worker_deployment_current_version("default", "d", b, "op", true, &[], true)
            })
            .unwrap();
            let manager = if n % 2 == 0 { "op" } else { "" };
            let t2 = run(&e, |i| {
                i.set_worker_deployment_manager("default", "d", "op", manager, &[])
            })
            .unwrap()
            .conflict_token;
            assert!(seen.insert(t1));
            assert!(seen.insert(t2));
        }
    }

    #[test]
    fn tombstones_expire_after_retention() {
        let e = Engine::open(crate::store::Store::open(":memory:").unwrap()).unwrap();
        run(&e, |i| {
            i.create_worker_deployment("default", "d", "op", "r")?;
            i.delete_worker_deployment("default", "d")
        })
        .unwrap();
        let manager = |e: &Arc<Engine>| {
            run(e, |i| i.set_worker_deployment_manager("default", "d", "x", "x", &[]))
                .unwrap_err()
                .message()
                .to_string()
        };
        assert_eq!(manager(&e), "workflow execution already completed");
        {
            let mut i = e.lock();
            let at = i.deployments.closed_deps.values_mut().next().unwrap();
            *at -= 400 * 24 * 3600 * 1000;
            i.deployments.last_sweep_ms = 0;
        }
        assert_eq!(
            manager(&e),
            "workflow not found for ID: temporal-sys-worker-deployment:d"
        );
    }

    #[test]
    fn poller_entries_go_with_the_version() {
        let e = Engine::open(crate::store::Store::open(":memory:").unwrap()).unwrap();
        run(&e, |i| {
            i.register_worker("default", "q", WF, "d", "b1")?;
            // Like Go, a poller without an identity isn't recorded.
            i.note_version_poller("default", "q", WF, "d", "b1", "");
            Ok(())
        })
        .unwrap();
        assert!(e.lock().deployments.pollers.is_empty());
        run(&e, |i| {
            i.note_version_poller("default", "q", WF, "d", "b1", "w");
            Ok(())
        })
        .unwrap();
        let err = run(&e, |i| {
            i.delete_worker_deployment_version("default", "d.b1", false, "op")
        })
        .unwrap_err();
        assert!(err.message().contains("has active pollers"), "{}", err.message());
        {
            let mut i = e.lock();
            for p in i.deployments.pollers.values_mut() {
                for seen in p.values_mut() {
                    *seen -= 10 * 60_000;
                }
            }
        }
        run(&e, |i| {
            i.delete_worker_deployment_version("default", "d.b1", false, "op")
        })
        .unwrap();
        assert!(e.lock().deployments.pollers.is_empty());
    }

    #[test]
    fn routing_names_are_family_names() {
        let tq = |name: &str, kind: enums::TaskQueueKind, normal: &str| taskqueue::TaskQueue {
            name: name.into(),
            kind: kind as i32,
            normal_name: normal.into(),
        };
        assert_eq!(routing_name(&tq("q", enums::TaskQueueKind::Normal, "")), "q");
        assert_eq!(routing_name(&tq("/_sys/q/2", enums::TaskQueueKind::Normal, "")), "q");
        assert_eq!(routing_name(&tq("sticky-1", enums::TaskQueueKind::Sticky, "q")), "q");
    }

    #[test]
    fn task_queue_view_of_a_version() {
        let e = Engine::open(crate::store::Store::open(":memory:").unwrap()).unwrap();
        run(&e, |i| {
            i.register_worker("default", "q", WF, "d", "b1")?;
            i.set_worker_deployment_current_version("default", "d", "d.b1", "op", false, &[], false)
                .map(|_| ())
        })
        .unwrap();
        let i = e.lock();
        let v = i.tq_version("default", "q", WF, "d", "b1").unwrap();
        assert_eq!(v.status, VStatus::Current as i32);
        assert!(i.tq_version("default", "q", WF, "d", "b2").is_none());
        assert_eq!(i.tq_routing("default", "q", WF).current, Some(ext("d", "b1")));
        assert_eq!(i.tq_routing("default", "q", WF).current_revision, 1);
    }

    #[test]
    fn routing_prefers_versioned_current() {
        let mut data = TqData::default();
        let rc = dpb::RoutingConfig {
            current_deployment_version: Some(ext("d", "b")),
            current_version_changed_time: Some(ts_from_ms(1000)),
            revision_number: 1,
            ..Default::default()
        };
        data.deployments.insert(
            "d".into(),
            TqDeployment {
                routing_config: Some(rc),
                versions: HashMap::from([("b".into(), Default::default())]),
            },
        );
        let (r, _) = calc_routing(Some(&data));
        assert_eq!(r.current, Some(ext("d", "b")));
        assert!(!r.is_ramping);
    }
}

// ---------------- the API (Go's frontend checks, then the change) ----------------

pub mod api {
    use std::sync::Arc;

    use super::*;
    use wsv1::set_worker_deployment_manager_request::NewManagerIdentity;

    fn request_id(id: &str) -> String {
        if id.is_empty() { new_id() } else { id.to_string() }
    }

    pub fn create_deployment(
        engine: &Arc<Engine>,
        r: wsv1::CreateWorkerDeploymentRequest,
    ) -> R<wsv1::CreateWorkerDeploymentResponse> {
        if r.deployment_name.is_empty() {
            return Err(invalid("deployment name cannot be empty"));
        }
        let rid = request_id(&r.request_id);
        let token = run(engine, |i| {
            i.create_worker_deployment(&r.namespace, &r.deployment_name, &r.identity, &rid)
        })?;
        Ok(wsv1::CreateWorkerDeploymentResponse { conflict_token: token })
    }

    pub fn create_version(
        engine: &Arc<Engine>,
        r: wsv1::CreateWorkerDeploymentVersionRequest,
    ) -> R<wsv1::CreateWorkerDeploymentVersionResponse> {
        let v = r.deployment_version.clone().unwrap_or_default();
        if v.deployment_name.is_empty() {
            return Err(invalid("deployment name cannot be empty"));
        }
        if v.build_id.is_empty() {
            return Err(invalid("build ID cannot be empty"));
        }
        let rid = request_id(&r.request_id);
        run(engine, |i| {
            i.create_worker_deployment_version(
                &r.namespace,
                &v.deployment_name,
                &v.build_id,
                &r.identity,
                &rid,
                r.compute_config.is_some(),
            )
        })?;
        Ok(Default::default())
    }

    pub fn delete_deployment(
        engine: &Arc<Engine>,
        r: wsv1::DeleteWorkerDeploymentRequest,
    ) -> R<wsv1::DeleteWorkerDeploymentResponse> {
        run(engine, |i| i.delete_worker_deployment(&r.namespace, &r.deployment_name))?;
        Ok(Default::default())
    }

    #[allow(deprecated)]
    pub fn delete_version(
        engine: &Arc<Engine>,
        r: wsv1::DeleteWorkerDeploymentVersionRequest,
    ) -> R<wsv1::DeleteWorkerDeploymentVersionResponse> {
        let version = match &r.deployment_version {
            Some(v) => v31(&v.deployment_name, &v.build_id),
            None => r.version.clone(),
        };
        run(engine, |i| {
            i.delete_worker_deployment_version(&r.namespace, &version, r.skip_drainage, &r.identity)
        })?;
        Ok(Default::default())
    }

    pub fn describe_deployment(
        engine: &Arc<Engine>,
        r: wsv1::DescribeWorkerDeploymentRequest,
    ) -> R<wsv1::DescribeWorkerDeploymentResponse> {
        engine
            .lock()
            .describe_worker_deployment(&r.namespace, &r.deployment_name)
    }

    #[allow(deprecated)]
    pub fn describe_version(
        engine: &Arc<Engine>,
        r: wsv1::DescribeWorkerDeploymentVersionRequest,
    ) -> R<wsv1::DescribeWorkerDeploymentVersionResponse> {
        let mut version = r.version.clone();
        if version.is_empty() {
            let Some(v) = &r.deployment_version else {
                return Err(invalid("deployment version cannot be empty"));
            };
            version = v31(&v.deployment_name, &v.build_id);
        }
        engine
            .lock()
            .describe_worker_deployment_version(&r.namespace, &version, r.report_task_queue_stats)
    }

    pub fn list_deployments(
        engine: &Arc<Engine>,
        r: wsv1::ListWorkerDeploymentsRequest,
    ) -> R<wsv1::ListWorkerDeploymentsResponse> {
        engine
            .lock()
            .list_worker_deployments(&r.namespace, r.page_size, &r.next_page_token)
    }

    #[allow(deprecated)]
    pub fn set_current(
        engine: &Arc<Engine>,
        r: wsv1::SetWorkerDeploymentCurrentVersionRequest,
    ) -> R<wsv1::SetWorkerDeploymentCurrentVersionResponse> {
        if r.deployment_name.is_empty() {
            return Err(invalid("deployment name cannot be empty"));
        }
        let mut version = r.version.clone();
        if version.is_empty() {
            version = if r.build_id.is_empty() {
                UNVERSIONED.to_string()
            } else {
                v31(&r.deployment_name, &r.build_id)
            };
        }
        let (prev, token) = run(engine, |i| {
            i.set_worker_deployment_current_version(
                &r.namespace,
                &r.deployment_name,
                &version,
                &r.identity,
                r.ignore_missing_task_queues,
                &r.conflict_token,
                r.allow_no_pollers,
            )
        })?;
        Ok(wsv1::SetWorkerDeploymentCurrentVersionResponse {
            conflict_token: token,
            previous_deployment_version: ext_from_v31(&prev),
            previous_version: prev,
        })
    }

    #[allow(deprecated)]
    pub fn set_ramping(
        engine: &Arc<Engine>,
        r: wsv1::SetWorkerDeploymentRampingVersionRequest,
    ) -> R<wsv1::SetWorkerDeploymentRampingVersionResponse> {
        let mut version = r.version.clone();
        if version.is_empty() {
            if r.build_id.is_empty() && r.percentage > 0.0 {
                version = UNVERSIONED.to_string();
            }
            if !r.build_id.is_empty() {
                version = v31(&r.deployment_name, &r.build_id);
            }
        }
        if version == UNVERSIONED && r.percentage == 0.0 && r.build_id.is_empty() {
            version.clear();
        }
        if r.percentage < 0.0 || r.percentage > 100.0 {
            return Err(invalid("Percentage must be between 0 and 100 (inclusive)"));
        }
        let (prev, prev_pct, token) = run(engine, |i| {
            i.set_worker_deployment_ramping_version(
                &r.namespace,
                &r.deployment_name,
                &version,
                r.percentage,
                &r.identity,
                r.ignore_missing_task_queues,
                &r.conflict_token,
                r.allow_no_pollers,
            )
        })?;
        Ok(wsv1::SetWorkerDeploymentRampingVersionResponse {
            conflict_token: token,
            previous_deployment_version: ext_from_v31(&prev),
            previous_version: prev,
            previous_percentage: prev_pct,
        })
    }

    pub fn set_manager(
        engine: &Arc<Engine>,
        r: wsv1::SetWorkerDeploymentManagerRequest,
    ) -> R<wsv1::SetWorkerDeploymentManagerResponse> {
        if r.identity.is_empty() {
            return Err(invalid("Identity is required"));
        }
        let manager = match &r.new_manager_identity {
            Some(NewManagerIdentity::Self_(true)) => r.identity.clone(),
            Some(NewManagerIdentity::ManagerIdentity(m)) => m.clone(),
            _ => String::new(),
        };
        run(engine, |i| {
            i.set_worker_deployment_manager(
                &r.namespace,
                &r.deployment_name,
                &r.identity,
                &manager,
                &r.conflict_token,
            )
        })
    }

    #[allow(deprecated)]
    pub fn update_metadata(
        engine: &Arc<Engine>,
        r: wsv1::UpdateWorkerDeploymentVersionMetadataRequest,
    ) -> R<wsv1::UpdateWorkerDeploymentVersionMetadataResponse> {
        if r.remove_entries.is_empty() && r.upsert_entries.is_empty() {
            return Err(invalid(
                "At least one of remove_entries or upsert_entries must be provided",
            ));
        }
        let v = r
            .deployment_version
            .clone()
            .or_else(|| ext_from_v31(&r.version))
            .unwrap_or_default();
        let metadata = run(engine, |i| {
            i.update_worker_deployment_version_metadata(
                &r.namespace,
                &v.deployment_name,
                &v.build_id,
                r.upsert_entries.clone(),
                r.remove_entries.clone(),
                &r.identity,
            )
        })?;
        Ok(wsv1::UpdateWorkerDeploymentVersionMetadataResponse { metadata })
    }

    pub fn update_compute_config(
        engine: &Arc<Engine>,
        r: wsv1::UpdateWorkerDeploymentVersionComputeConfigRequest,
    ) -> R<wsv1::UpdateWorkerDeploymentVersionComputeConfigResponse> {
        let v = r.deployment_version.clone().unwrap_or_default();
        if v.deployment_name.is_empty() {
            return Err(invalid("deployment name cannot be empty"));
        }
        if v.build_id.is_empty() {
            return Err(invalid("build ID cannot be empty"));
        }
        run(engine, |i| {
            i.update_worker_deployment_version_compute_config(&r.namespace, &v.deployment_name, &v.build_id)
        })?;
        Ok(Default::default())
    }

    /// Answers like a Go server with the worker controller off (`workercontroller.enabled`, its
    /// default): there is never a prior compute config to validate against.
    pub fn validate_compute_config(
        r: wsv1::ValidateWorkerDeploymentVersionComputeConfigRequest,
    ) -> R<wsv1::ValidateWorkerDeploymentVersionComputeConfigResponse> {
        if r.compute_config_scaling_groups.is_empty() || !r.remove_compute_config_scaling_groups.is_empty() {
            return Err(invalid(
                "No prior compute config found, which means nothing can be removed and something needs to be added to be valid",
            ));
        }
        Err(invalid(format!(
            "worker controller is disabled in namespace {}",
            r.namespace
        )))
    }
}
