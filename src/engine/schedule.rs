//! Schedules: the Schedules API and the scheduler that starts their workflows.
//!
//! The Go server runs each schedule as a workflow (service/worker/scheduler, workflow.go); here
//! the same logic runs natively, one record per schedule, saved to SQLite after every change and
//! woken by the schedule loop at its next action time. What it does follows the Go scheduler's
//! current version step for step: the time range since the last action is turned into buffered
//! starts (catchup window, pause, remaining actions, update time), signals (patches and updates)
//! are applied, backfills run ten at a time, and the buffer is drained through the overlap
//! policies, starting workflows named `<id>-<nominal time>` with the scheduled-start search
//! attributes. Started workflows are watched (only the first running one, as the Go watcher
//! activity does) or refreshed before each new start, which updates recent actions, pause on
//! failure and the last completion result.

use prost::Message;

use super::schedule_spec::{CompiledSpec, Nanos, SEC, clean_spec, dur_ns, ns_dur, ns_ts, ts_ns};
use super::*;
use crate::proto::temporal::api::schedule::v1 as sched_pb;
use crate::proto::temporal::server::api::schedule::v1 as ipb;
use enums::ScheduleOverlapPolicy as OP;

pub const WORKFLOW_ID_PREFIX: &str = "temporal-sys-scheduler:";
const MAX_ID_LENGTH: usize = 255;
const NOTES_SIZE_LIMIT: usize = 1000;
const DEFAULT_CATCHUP: Nanos = 365 * 24 * 3600 * SEC;
const MIN_CATCHUP: Nanos = 10 * SEC;
const RETENTION: Nanos = 7 * 24 * 3600 * SEC;
const FUTURE_ACTIONS: usize = 10;
const RECENT_ACTIONS: usize = 10;
const FUTURE_ACTIONS_LIST: usize = 5;
const RECENT_ACTIONS_LIST: usize = 5;
const MAX_BUFFER: usize = 1000;
const BACKFILLS_PER_ITERATION: i64 = 10;
const SPEC_FIELD_LIMIT: usize = 10;
const MAX_MATCHING_TIMES: usize = 1000;
const LIST_MAX_PAGE_SIZE: i32 = 1000;
/// How often a started workflow the scheduler waits on is checked.
pub const WATCH_INTERVAL_MS: i64 = 100;
/// How long before a watcher whose chain couldn't be resolved is installed again (the longest
/// retry interval of Go's watcher activity).
const WATCH_RETRY: Nanos = 30 * SEC;

/// A schedule as saved: the Go scheduler workflow's input (schedule, info, internal state) plus
/// what the workflow itself carried (memo, search attributes, whether it has closed).
#[derive(Clone, PartialEq, Message)]
pub struct SchedRecord {
    #[prost(message, optional, tag = "1")]
    pub args: Option<ipb::StartScheduleArgs>,
    #[prost(message, optional, tag = "2")]
    pub memo: Option<common::Memo>,
    #[prost(message, optional, tag = "3")]
    pub search_attributes: Option<common::SearchAttributes>,
    #[prost(bool, tag = "4")]
    pub closed: bool,
    #[prost(string, tag = "5")]
    pub request_id: String,
    #[prost(int64, tag = "6")]
    pub created_ns: i64,
    /// When the schedule was deleted or expired (it is purged after the namespace retention).
    #[prost(int64, tag = "7")]
    pub closed_ns: i64,
}

#[derive(Clone, Debug, Default)]
struct WatchResult {
    status: i32,
    result: Option<common::Payloads>,
    failure: Option<failure::Failure>,
    close_time: Option<prost_types::Timestamp>,
}

pub struct Sched {
    pub ns: String,
    pub id: String,
    schedule: sched_pb::Schedule,
    info: sched_pb::ScheduleInfo,
    st: ipb::InternalState,
    memo: Option<common::Memo>,
    sa: Option<common::SearchAttributes>,
    pub closed: bool,
    request_id: String,
    created_ns: i64,
    closed_ns: i64,
    cspec: Option<CompiledSpec>,
    /// When the scheduler next wakes up (0: only a signal or a watched workflow wakes it).
    pub wake_ns: Nanos,
    /// The started workflow whose close wakes the scheduler (Go's long-poll watcher).
    watching: Option<common::WorkflowExecution>,
}

fn now_ns() -> Nanos {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

fn rfc3339_sec(ns: Nanos) -> String {
    let c = super::schedule_spec::Tz::utc().civil(ns.div_euclid(SEC));
    format!("{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z", c.y, c.mo, c.d, c.h, c.mi, c.s)
}

fn json_payload(json: String) -> common::Payload {
    common::Payload {
        metadata: [("encoding".to_string(), b"json/plain".to_vec())].into(),
        data: json.into_bytes(),
        ..Default::default()
    }
}

fn tail<T: Clone>(v: &[T], n: usize) -> Vec<T> {
    v[v.len().saturating_sub(n)..].to_vec()
}

fn token_bytes(t: i64) -> Vec<u8> {
    (t as u64).to_be_bytes().to_vec()
}

/// What ProcessBuffer decided (Go's buffer.go).
#[derive(Default)]
struct BufferAction {
    overlapping: Vec<ipb::BufferedStart>,
    non_overlapping: Option<ipb::BufferedStart>,
    new_buffer: Vec<ipb::BufferedStart>,
    need_cancel: bool,
    need_terminate: bool,
    overlap_skipped: i64,
}

fn process_buffer_starts(buffer: &[ipb::BufferedStart], running: bool, resolve: impl Fn(i32) -> OP) -> BufferAction {
    let mut a = BufferAction::default();
    for start in buffer {
        let policy = resolve(start.overlap_policy);
        if policy == OP::AllowAll {
            a.overlapping.push(start.clone());
            continue;
        }
        if !running && a.non_overlapping.is_none() {
            a.non_overlapping = Some(start.clone());
            continue;
        }
        match policy {
            OP::Skip => a.overlap_skipped += 1,
            OP::BufferOne => {
                if a.new_buffer.is_empty() {
                    a.new_buffer.push(start.clone());
                } else {
                    a.overlap_skipped += 1;
                }
            }
            OP::BufferAll => a.new_buffer.push(start.clone()),
            OP::CancelOther | OP::TerminateOther => {
                if running {
                    if policy == OP::CancelOther {
                        a.need_cancel = true;
                    } else {
                        a.need_terminate = true;
                    }
                    a.new_buffer.push(start.clone());
                } else {
                    a.non_overlapping = Some(start.clone());
                }
            }
            _ => {}
        }
    }
    if a.need_cancel || a.need_terminate {
        a.overlapping.clear();
    }
    a
}

impl Sched {
    fn from_record(ns: &str, id: &str, rec: SchedRecord) -> Sched {
        let args = rec.args.unwrap_or_default();
        let mut s = Sched {
            ns: ns.to_string(),
            id: id.to_string(),
            schedule: args.schedule.unwrap_or_default(),
            info: args.info.unwrap_or_default(),
            st: args.state.unwrap_or_default(),
            memo: rec.memo,
            sa: rec.search_attributes,
            closed: rec.closed,
            request_id: rec.request_id,
            created_ns: rec.created_ns,
            closed_ns: rec.closed_ns,
            cspec: None,
            wake_ns: 0,
            watching: None,
        };
        s.ensure_fields();
        s.compile_spec();
        s
    }

    fn record(&self) -> SchedRecord {
        SchedRecord {
            args: Some(ipb::StartScheduleArgs {
                schedule: Some(self.schedule.clone()),
                info: Some(self.info.clone()),
                initial_patch: None,
                state: Some(self.st.clone()),
            }),
            memo: self.memo.clone(),
            search_attributes: self.sa.clone(),
            closed: self.closed,
            request_id: self.request_id.clone(),
            created_ns: self.created_ns,
            closed_ns: self.closed_ns,
        }
    }

    fn sstate(&mut self) -> &mut sched_pb::ScheduleState {
        self.schedule.state.get_or_insert_default()
    }

    fn paused(&self) -> bool {
        self.schedule.state.as_ref().is_some_and(|s| s.paused)
    }

    fn policies(&self) -> sched_pb::SchedulePolicies {
        self.schedule.policies.unwrap_or_default()
    }

    fn catchup_window(&self) -> Nanos {
        match &self.schedule.policies.as_ref().and_then(|p| p.catchup_window) {
            None => DEFAULT_CATCHUP,
            Some(d) => dur_ns(&Some(*d)).max(MIN_CATCHUP),
        }
    }

    fn resolve(&self, policy: i32) -> OP {
        let mut p = OP::try_from(policy).unwrap_or(OP::Unspecified);
        if p == OP::Unspecified {
            p = OP::try_from(self.policies().overlap_policy).unwrap_or(OP::Unspecified);
        }
        if p == OP::Unspecified { OP::Skip } else { p }
    }

    fn ensure_fields(&mut self) {
        self.schedule.spec.get_or_insert_default();
        self.schedule.action.get_or_insert_default();
        self.schedule.policies.get_or_insert_default();
        let overlap = self.resolve(0) as i32;
        let catchup = self.catchup_window();
        let p = self.schedule.policies.get_or_insert_default();
        p.overlap_policy = overlap;
        p.catchup_window = Some(ns_dur(catchup));
        self.schedule.state.get_or_insert_default();
    }

    fn compile_spec(&mut self) {
        match CompiledSpec::new(self.schedule.spec.as_ref().unwrap_or(&Default::default())) {
            Ok(c) => {
                self.info.invalid_schedule_error.clear();
                self.cspec = Some(c);
            }
            Err(e) => {
                self.info.invalid_schedule_error = e;
                self.cspec = None;
            }
        }
    }

    fn seed(&self) -> String {
        format!("{}-{}", self.st.namespace_id, self.st.schedule_id)
    }

    fn next_time(&self, after: Nanos) -> super::schedule_spec::NextTime {
        match &self.cspec {
            Some(c) => c.next_time(&self.seed(), after),
            None => Default::default(),
        }
    }

    fn inc_seq(&mut self) {
        self.st.conflict_token += 1;
    }

    fn can_take_action(&mut self, manual: bool, decrement: bool) -> bool {
        if manual {
            return true;
        }
        let st = self.sstate();
        if st.paused {
            return false;
        }
        if !st.limited_actions {
            return true;
        }
        if st.remaining_actions > 0 {
            if decrement {
                st.remaining_actions -= 1;
                self.inc_seq();
            }
            return true;
        }
        false
    }

    fn update_time(&self) -> Nanos {
        ts_ns(&self.info.update_time)
    }

    fn add_start(&mut self, nominal: Nanos, actual: Nanos, policy: i32, manual: bool) {
        if self.st.buffered_starts.len() >= MAX_BUFFER {
            self.info.buffer_dropped += 1;
            return;
        }
        self.st.buffered_starts.push(ipb::BufferedStart {
            nominal_time: Some(ns_ts(nominal)),
            actual_time: Some(ns_ts(actual)),
            overlap_policy: policy,
            manual,
            ..Default::default()
        });
        self.st.need_refresh = true;
    }

    /// Go's processTimeRange: buffer the actions due in (start, end]; returns the next action
    /// time after the range and the time of the last action taken.
    fn process_time_range(
        &mut self,
        start: Nanos,
        end: Nanos,
        policy: i32,
        manual: bool,
        mut limit: Option<&mut i64>,
    ) -> (Nanos, Nanos) {
        if self.cspec.is_none() {
            return (0, end);
        }
        let catchup = self.catchup_window();
        if !self.can_take_action(manual, false) {
            return (self.next_time(end).next, end);
        }
        let mut last_action = start;
        let mut next = self.next_time(start);
        while next.next != 0 && next.next <= end {
            if !manual && self.update_time() > next.next {
                next = self.next_time(next.next);
                continue;
            }
            if !manual && end - next.next > catchup {
                self.info.missed_catchup_window += 1;
                next = self.next_time(next.next);
                continue;
            }
            self.add_start(next.nominal, next.next, policy, manual);
            last_action = next.next;
            if let Some(l) = limit.as_deref_mut() {
                *l -= 1;
                if *l <= 0 {
                    break;
                }
            }
            next = self.next_time(next.next);
        }
        (next.next, last_action)
    }

    fn process_patch(&mut self, mut patch: sched_pb::SchedulePatch, now: Nanos) {
        if let Some(t) = &patch.trigger_immediately {
            let mut at = ts_ns(&t.scheduled_time);
            if t.scheduled_time.is_none() || at == 0 {
                at = now;
            }
            self.add_start(at, at, t.overlap_policy, true);
        }
        for mut bfr in std::mem::take(&mut patch.backfill_request) {
            bfr.start_time = Some(ns_ts(ts_ns(&bfr.start_time).saturating_sub(1_000_000)));
            if self.st.ongoing_backfills.len() >= MAX_BUFFER {
                self.info.buffer_dropped += 1;
                continue;
            }
            self.st.ongoing_backfills.push(bfr);
        }
        if !patch.pause.is_empty() {
            let st = self.sstate();
            st.paused = true;
            st.notes = patch.pause.clone();
            self.inc_seq();
        }
        if !patch.unpause.is_empty() {
            let st = self.sstate();
            st.paused = false;
            st.notes = patch.unpause.clone();
            self.inc_seq();
        }
    }

    fn process_update(&mut self, req: ipb::FullUpdateRequest, now: Nanos) {
        if req.conflict_token != 0 && req.conflict_token != self.st.conflict_token {
            return;
        }
        let s = req.schedule.unwrap_or_default();
        self.schedule.spec = s.spec;
        self.schedule.action = s.action;
        self.schedule.policies = s.policies;
        self.schedule.state = s.state;
        self.ensure_fields();
        self.compile_spec();
        if let Some(sa) = req.search_attributes {
            // The new set replaces the custom search attributes; an empty one removes them all.
            self.sa = if sa.indexed_fields.is_empty() { None } else { Some(sa) };
        }
        self.info.update_time = Some(ns_ts(now));
        self.inc_seq();
    }

    fn process_backfills(&mut self) {
        let mut limit = BACKFILLS_PER_ITERATION;
        while !self.st.ongoing_backfills.is_empty() && limit > 0 && self.st.buffered_starts.len() < MAX_BUFFER / 2 {
            let bfr = self.st.ongoing_backfills[0];
            let (start, end) = (ts_ns(&bfr.start_time), ts_ns(&bfr.end_time));
            let (next, _) = self.process_time_range(start, end, bfr.overlap_policy, true, Some(&mut limit));
            if next == 0 || next > end {
                self.st.ongoing_backfills.remove(0);
            } else {
                self.st.ongoing_backfills[0].start_time = Some(ns_ts(next));
            }
        }
    }

    fn more_allow_all_backfills(&self) -> bool {
        self.st
            .ongoing_backfills
            .first()
            .is_some_and(|b| self.resolve(b.overlap_policy) == OP::AllowAll)
    }

    fn last_event(&self) -> Nanos {
        let mut t = self
            .info
            .recent_actions
            .last()
            .map(|a| ts_ns(&a.actual_time))
            .unwrap_or(0);
        t = t.max(ts_ns(&self.info.create_time));
        t.max(self.update_time())
    }

    fn retention_expiration(&mut self, next_wakeup: Nanos) -> Nanos {
        if self.paused() || (next_wakeup != 0 && self.can_take_action(false, false)) || self.more_allow_all_backfills()
        {
            return 0;
        }
        self.last_event() + RETENTION
    }

    /// Go's getFutureActionTimes.
    fn future_action_times(&self, n: usize) -> Vec<prost_types::Timestamp> {
        let st = self.schedule.state.clone().unwrap_or_default();
        let n = if st.limited_actions {
            n.min(st.remaining_actions.max(0) as usize)
        } else {
            n
        };
        if self.cspec.is_none() {
            return vec![];
        }
        let mut out = vec![];
        let mut t = ts_ns(&self.st.last_processed_time);
        while out.len() < n {
            t = self.next_time(t).next;
            if t == 0 {
                break;
            }
            if self.update_time() > t {
                continue;
            }
            out.push(ns_ts(t));
        }
        out
    }

    fn list_info(&self) -> sched_pb::ScheduleListInfo {
        let mut spec = self.schedule.spec.clone().unwrap_or_default();
        spec.timezone_data.clear();
        spec.exclude_structured_calendar.truncate(SPEC_FIELD_LIMIT);
        spec.interval.truncate(SPEC_FIELD_LIMIT);
        spec.structured_calendar.truncate(SPEC_FIELD_LIMIT);
        clean_spec(&mut spec);
        let st = self.schedule.state.clone().unwrap_or_default();
        sched_pb::ScheduleListInfo {
            spec: Some(spec),
            workflow_type: self.start_action().and_then(|a| a.workflow_type.clone()),
            notes: st.notes,
            paused: st.paused,
            recent_actions: tail(&self.info.recent_actions, RECENT_ACTIONS_LIST),
            future_action_times: self.future_action_times(FUTURE_ACTIONS_LIST),
            ..Default::default()
        }
    }

    fn start_action(&self) -> Option<&workflow_pb::NewWorkflowExecutionInfo> {
        match self.schedule.action.as_ref()?.action.as_ref()? {
            sched_pb::schedule_action::Action::StartWorkflow(w) => Some(w),
        }
    }

    fn identity(&self) -> String {
        format!("temporal-scheduler-{}-{}", self.st.namespace, self.st.schedule_id)
    }

    /// Search attributes as the Go frontend shows them for a schedule (its own ones removed).
    fn clean_search_attributes(&self) -> Option<common::SearchAttributes> {
        let mut sa = self.sa.clone()?;
        for k in [
            "TemporalSchedulePaused",
            "TemporalScheduleInfoJSON",
            "BinaryChecksums",
            "BuildIds",
            "TemporalNamespaceDivision",
        ] {
            sa.indexed_fields.remove(k);
        }
        if sa.indexed_fields.is_empty() { None } else { Some(sa) }
    }

    fn clean_memo(&self) -> Option<common::Memo> {
        let mut m = self.memo.clone()?;
        m.fields.remove("ScheduleInfo");
        if m.fields.is_empty() { None } else { Some(m) }
    }

    fn process_watcher_result(&mut self, id: &str, res: WatchResult, long: bool) {
        use enums::WorkflowExecutionStatus as WS;
        if res.status == WS::Running as i32 {
            return;
        }
        if let Some(i) = self.info.running_workflows.iter().position(|e| e.workflow_id == id) {
            self.info.running_workflows.remove(i);
        }
        if let Some(a) = self
            .info
            .recent_actions
            .iter_mut()
            .find(|a| a.start_workflow_result.as_ref().is_some_and(|r| r.workflow_id == id))
        {
            a.start_workflow_status = res.status;
        }
        let failed = res.status == WS::Failed as i32 || res.status == WS::TimedOut as i32;
        if self.policies().pause_on_failure && failed && !self.paused() {
            let notes = if res.status == WS::Failed as i32 {
                let msg = res.failure.as_ref().map(|f| f.message.clone()).unwrap_or_default();
                format!("paused due to workflow failure: {id}: {msg}")
            } else {
                format!("paused due to workflow timeout: {id}")
            };
            let st = self.sstate();
            st.paused = true;
            st.notes = notes;
            self.inc_seq();
        }
        if res.result.is_some() {
            self.st.last_completion_result = res.result;
            self.st.continued_failure = None;
        } else if res.failure.is_some() {
            self.st.continued_failure = res.failure;
        }
        if long && let Some(next) = self.st.buffered_starts.first_mut() {
            next.desired_time = res.close_time;
        }
    }
}

impl Inner {
    // ---------- loading and saving ----------

    pub(crate) fn load_schedules(&mut self) -> anyhow::Result<()> {
        let now = now_ns();
        for (ns, id, data) in self.store.load_schedules()? {
            let rec = SchedRecord::decode(data.as_slice())?;
            let mut s = Sched::from_record(&ns, &id, rec);
            if !s.closed {
                // Catch up on whatever came due while the server was down.
                s.wake_ns = now;
            } else if s.closed_ns == 0 {
                s.closed_ns = now;
            }
            self.schedules.insert((ns, id), s);
        }
        Ok(())
    }

    /// Put a changed schedule back and queue its row: it is written in the same transaction as
    /// the runs it started, when this change commits. The schedule stays in memory even if that
    /// write fails (the next commit writes its latest state).
    fn save_sched(&mut self, s: Sched) -> R<()> {
        let rec = s.record().encode_to_vec();
        self.store.queue_schedule(&s.ns, &s.id, Some(rec));
        self.schedules.insert((s.ns.clone(), s.id.clone()), s);
        self.schedule_notify.notify_one();
        Ok(())
    }

    /// The namespace's retention: how long a closed schedule is kept (like a closed workflow).
    fn retention_of(&self, ns: &str) -> Nanos {
        self.namespaces
            .get(ns)
            .and_then(|n| n.desc.config.as_ref())
            .map(|c| dur_ns(&c.workflow_execution_retention_ttl))
            .unwrap_or(0)
    }

    /// Remove closed schedules whose retention has passed; returns the next purge time.
    fn purge_closed_schedules(&mut self, now: Nanos) -> Option<Nanos> {
        let mut next: Option<Nanos> = None;
        let mut gone = vec![];
        for (k, s) in self.schedules.iter().filter(|(_, s)| s.closed) {
            let at = s.closed_ns.saturating_add(self.retention_of(&s.ns));
            if at <= now {
                gone.push(k.clone());
            } else {
                next = Some(next.map_or(at, |n| n.min(at)));
            }
        }
        for k in gone {
            self.schedules.remove(&k);
            self.store.queue_schedule(&k.0, &k.1, None);
        }
        next
    }

    fn take_open_sched(&mut self, ns: &str, id: &str) -> Option<Sched> {
        let key = (ns.to_string(), id.to_string());
        if self.schedules.get(&key).is_some_and(|s| !s.closed) {
            self.schedules.remove(&key)
        } else {
            None
        }
    }

    // ---------- the scheduler ----------

    /// A run's status, first run id and (when closed) close event, without keeping a closed run
    /// in memory: runs not already loaded are read straight from the store.
    fn run_view(&self, key: &Key) -> Option<(i32, String, Option<history::HistoryEvent>)> {
        let view = |s: &ExecState, events: &[history::HistoryEvent]| {
            let close = if s.is_open() { None } else { events.last().cloned() };
            (s.status, s.first_run_id.clone(), close)
        };
        if let Some(ex) = self.execs.get(key) {
            return Some(view(&ex.s, &ex.events));
        }
        let (s, events) = self.store.load_execution(&key.0, &key.1).ok()??;
        Some(view(&s, &events))
    }

    /// The status of a started workflow, following its chain (Go's WatchWorkflow activity).
    fn watch_workflow(&self, ns: &str, wid: &str, first_run_id: &str) -> Option<WatchResult> {
        use enums::WorkflowExecutionStatus as WS;
        use history::history_event::Attributes as A;
        let Some(cur) = self.current.get(&(ns.to_string(), wid.to_string())) else {
            return Some(WatchResult::default());
        };
        let Some(mut view) = self.run_view(&(ns.to_string(), cur.clone())) else {
            return Some(WatchResult::default());
        };
        if view.1 != first_run_id {
            // Something else runs under this id now: look at the chain the schedule started.
            let Some(v) = self.run_view(&(ns.to_string(), first_run_id.to_string())) else {
                return Some(WatchResult::default());
            };
            if v.1 != first_run_id {
                return None;
            }
            view = v;
        }
        for _ in 0..1000 {
            let (status, _, close) = view;
            let Some(ev) = close else {
                return Some(WatchResult {
                    status: WS::Running as i32,
                    ..Default::default()
                });
            };
            if status == WS::Paused as i32 {
                return Some(WatchResult {
                    status: WS::Running as i32,
                    ..Default::default()
                });
            }
            let follow = |r: &str| (!r.is_empty()).then(|| r.to_string());
            let mut res = WatchResult {
                status,
                close_time: ev.event_time,
                ..Default::default()
            };
            let next = match ev.attributes {
                Some(A::WorkflowExecutionCompletedEventAttributes(a)) => {
                    res.result = a.result;
                    follow(&a.new_execution_run_id)
                }
                Some(A::WorkflowExecutionFailedEventAttributes(a)) => {
                    res.failure = a.failure;
                    follow(&a.new_execution_run_id)
                }
                Some(A::WorkflowExecutionTimedOutEventAttributes(a)) => follow(&a.new_execution_run_id),
                Some(A::WorkflowExecutionContinuedAsNewEventAttributes(a)) => follow(&a.new_execution_run_id),
                _ => None,
            };
            match next {
                None => return Some(res),
                Some(r) => match self.run_view(&(ns.to_string(), r)) {
                    Some(v) => view = v,
                    None => return Some(WatchResult::default()),
                },
            }
        }
        None
    }

    fn refresh_workflows(&mut self, s: &mut Sched) {
        for ex in s.info.running_workflows.clone() {
            if let Some(res) = self.watch_workflow(&s.ns, &ex.workflow_id, &ex.run_id) {
                s.process_watcher_result(&ex.workflow_id, res, false);
            }
        }
    }

    fn start_scheduled(
        &mut self,
        s: &Sched,
        start: &ipb::BufferedStart,
        w: &workflow_pb::NewWorkflowExecutionInfo,
        now: Nanos,
    ) -> R<sched_pb::ScheduleActionResult> {
        self.check_ns(&s.ns, super::namespace::ALLOW_START)?;
        let nominal = ts_ns(&start.nominal_time).div_euclid(SEC) * SEC;
        let workflow_id = format!("{}-{}", w.workflow_id, rfc3339_sec(nominal));
        let (mut last, mut cont) = (s.st.last_completion_result.clone(), s.st.continued_failure.clone());
        if start.overlap_policy == OP::AllowAll as i32 {
            last = None;
            cont = None;
        }
        let reuse = if start.manual {
            enums::WorkflowIdReusePolicy::AllowDuplicate
        } else {
            enums::WorkflowIdReusePolicy::RejectDuplicate
        };
        let mut fields = w
            .search_attributes
            .clone()
            .map(|a| a.indexed_fields)
            .unwrap_or_default();
        fields.insert(
            "TemporalScheduledStartTime".into(),
            json_payload(format!("\"{}\"", rfc3339_sec(nominal))),
        );
        fields.insert(
            "TemporalScheduledById".into(),
            json_payload(serde_json::to_string(&s.st.schedule_id).unwrap_or_default()),
        );
        let req = wsv1::StartWorkflowExecutionRequest {
            namespace: s.ns.clone(),
            workflow_id: workflow_id.clone(),
            workflow_type: w.workflow_type.clone(),
            task_queue: w.task_queue.clone(),
            input: w.input.clone(),
            workflow_execution_timeout: w.workflow_execution_timeout,
            workflow_run_timeout: w.workflow_run_timeout,
            workflow_task_timeout: w.workflow_task_timeout,
            identity: s.identity(),
            request_id: new_id(),
            workflow_id_reuse_policy: reuse as i32,
            retry_policy: w.retry_policy.clone(),
            memo: w.memo.clone(),
            search_attributes: Some(common::SearchAttributes { indexed_fields: fields }),
            header: w.header.clone(),
            last_completion_result: last,
            continued_failure: cont,
            user_metadata: w.user_metadata.clone(),
            priority: w.priority.clone(),
            versioning_override: w.versioning_override.clone(),
            ..Default::default()
        };
        let (run_id, _) = self.start_workflow(req)?;
        Ok(sched_pb::ScheduleActionResult {
            schedule_time: start.actual_time,
            actual_time: Some(ns_ts(now.max(now_ns()))),
            start_workflow_result: Some(common::WorkflowExecution { workflow_id, run_id }),
            start_workflow_status: enums::WorkflowExecutionStatus::Running as i32,
        })
    }

    /// The current run of a started workflow, if it is still the chain the schedule started.
    fn chain_run(&mut self, ns: &str, ex: &common::WorkflowExecution) -> Option<Key> {
        let rid = self.current.get(&(ns.to_string(), ex.workflow_id.clone()))?.clone();
        let key = (ns.to_string(), rid);
        if !self.ensure_loaded(&key).ok()? || self.execs[&key].s.first_run_id != ex.run_id {
            return None;
        }
        Some(key)
    }

    /// Go's processBuffer; true when there may be more to do right away.
    fn process_buffer(&mut self, s: &mut Sched, now: Nanos) -> bool {
        if s.st.need_refresh {
            self.refresh_workflows(s);
            s.st.need_refresh = false;
        }
        let Some(w) = s.start_action().cloned() else {
            s.st.buffered_starts.clear();
            return false;
        };
        if s.st.buffered_starts.is_empty() {
            return false;
        }
        let running = !s.info.running_workflows.is_empty();
        let action = process_buffer_starts(&s.st.buffered_starts, running, |p| s.resolve(p));
        s.st.buffered_starts = action.new_buffer;
        s.info.overlap_skipped += action.overlap_skipped;
        let mut try_again = false;
        let mut starts: Vec<(ipb::BufferedStart, bool)> = action.overlapping.into_iter().map(|b| (b, false)).collect();
        if let Some(b) = action.non_overlapping {
            starts.push((b, true));
        }
        for (start, non_overlapping) in starts {
            if !s.can_take_action(start.manual, true) {
                try_again = true;
                continue;
            }
            match self.start_scheduled(s, &start, &w, now) {
                Err(e) => {
                    tracing::debug!("schedule {} could not start a workflow: {}", s.id, e.message());
                    try_again = true;
                }
                Ok(result) => {
                    s.info.action_count += 1;
                    s.info.recent_actions.push(result.clone());
                    s.info.recent_actions = tail(&s.info.recent_actions, RECENT_ACTIONS);
                    if non_overlapping && let Some(r) = result.start_workflow_result {
                        s.info.running_workflows.push(r);
                    }
                }
            }
        }
        if action.need_terminate || action.need_cancel {
            let identity = s.identity();
            for ex in s.info.running_workflows.clone() {
                let Some(key) = self.chain_run(&s.ns, &ex) else {
                    continue;
                };
                let r = if action.need_terminate {
                    self.terminate_key(&key, "terminated by schedule overlap policy", None, &identity)
                } else {
                    self.request_cancel_key(&key, "cancelled by schedule overlap policy", &identity, None)
                };
                if let Err(e) = r {
                    tracing::debug!(
                        "schedule {}: overlap policy on {} failed: {}",
                        s.id,
                        ex.workflow_id,
                        e.message()
                    );
                }
            }
        }
        if !s.st.buffered_starts.is_empty() && s.watching.is_none() {
            s.watching = s.info.running_workflows.first().cloned();
        }
        try_again
    }

    /// One pass of the Go scheduler's main loop at `now`, with an optional signal.
    fn iterate(
        &mut self,
        s: &mut Sched,
        now: Nanos,
        patch: Option<sched_pb::SchedulePatch>,
        update: Option<ipb::FullUpdateRequest>,
    ) {
        let t1 = ts_ns(&s.st.last_processed_time);
        let t2 = now.max(t1);
        let (mut next_wakeup, last_action) = s.process_time_range(t1, t2, 0, false, None);
        s.st.last_processed_time = Some(ns_ts(last_action));
        if let Some(p) = patch {
            s.process_patch(p, now);
        }
        if let Some(u) = update {
            s.process_update(u, now);
            next_wakeup = s.process_time_range(last_action, t2, 0, false, None).0;
        }
        s.process_backfills();
        while self.process_buffer(s, now) {}
        let exp = s.retention_expiration(next_wakeup);
        if exp != 0 && exp <= now {
            s.closed = true;
            s.closed_ns = now;
            s.wake_ns = 0;
            s.watching = None;
            return;
        }
        if s.more_allow_all_backfills() {
            next_wakeup = now + SEC;
        } else if !s.can_take_action(false, false) {
            next_wakeup = 0;
        }
        let exp = s.retention_expiration(next_wakeup);
        if exp != 0 {
            next_wakeup = exp;
        }
        s.wake_ns = next_wakeup;
    }

    /// Run every schedule that is due (its wake-up time passed, or a watched workflow closed).
    /// Returns when the loop should look again (ms since the epoch), if ever.
    pub fn schedule_tick(&mut self) -> Option<i64> {
        let now = now_ns();
        let keys: Vec<_> = self
            .schedules
            .iter()
            .filter(|(_, s)| !s.closed && (s.watching.is_some() || (s.wake_ns != 0 && s.wake_ns <= now)))
            .map(|(k, _)| k.clone())
            .collect();
        for k in keys {
            let Some(mut s) = self.schedules.remove(&k) else {
                continue;
            };
            let mut run = s.wake_ns != 0 && s.wake_ns <= now;
            if let Some(w) = s.watching.clone() {
                match self.watch_workflow(&s.ns, &w.workflow_id, &w.run_id) {
                    Some(res) if res.status != enums::WorkflowExecutionStatus::Running as i32 => {
                        s.watching = None;
                        s.process_watcher_result(&w.workflow_id, res, true);
                        run = true;
                    }
                    Some(_) => {}
                    None => {
                        // The chain can't be resolved (Go's errWrongChain): drop the watcher and
                        // let a later pass install a new one, after the watcher's retry delay.
                        s.watching = None;
                        let retry = now + WATCH_RETRY;
                        s.wake_ns = if s.wake_ns == 0 { retry } else { s.wake_ns.min(retry) };
                    }
                }
            }
            if run {
                self.iterate(&mut s, now, None, None);
                if let Err(e) = self.save_sched(s) {
                    tracing::error!("saving schedule failed: {}", e.message());
                }
            } else {
                self.schedules.insert(k, s);
            }
        }
        let mut next: Option<i64> = self.purge_closed_schedules(now).map(|t| t.div_euclid(1_000_000) + 1);
        for s in self.schedules.values().filter(|s| !s.closed) {
            let at = if s.watching.is_some() {
                Some(now / 1_000_000 + WATCH_INTERVAL_MS)
            } else if s.wake_ns != 0 {
                Some(s.wake_ns.div_euclid(1_000_000) + 1)
            } else {
                None
            };
            if let Some(at) = at {
                next = Some(next.map_or(at, |n: i64| n.min(at)));
            }
        }
        next
    }

    // ---------- the API ----------

    pub fn create_schedule(&mut self, r: wsv1::CreateScheduleRequest) -> R<wsv1::CreateScheduleResponse> {
        let wid = format!("{WORKFLOW_ID_PREFIX}{}", r.schedule_id);
        check_workflow_id(&wid)?;
        if r.request_id.is_empty() {
            return Err(invalid("RequestId is not set on request."));
        }
        if r.request_id.len() > MAX_ID_LENGTH {
            return Err(invalid("RequestId length exceeds limit."));
        }
        let mut schedule = r.schedule.unwrap_or_default();
        validate_overlap_policies(Some(&schedule), r.initial_patch.as_ref())?;
        validate_patch_timestamps(r.initial_patch.as_ref())?;
        canonicalize_schedule(&mut schedule)?;
        if r.initial_patch
            .as_ref()
            .is_some_and(|p| p.time_skipping_config.is_some())
        {
            return Err(Status::permission_denied(
                "schedule time skipping is not enabled for the namespace",
            ));
        }
        if let Some(w) = start_action_mut(&mut schedule) {
            validate_start_workflow(w)?;
        }
        let ns_id = self.ns_id(&r.namespace)?;
        if r.schedule_id.is_empty() {
            return Err(invalid("Can't load workflow execution.  WorkflowId not set."));
        }
        let key = (r.namespace.clone(), r.schedule_id.clone());
        if let Some(existing) = self.schedules.get(&key)
            && !existing.closed
        {
            if existing.request_id == r.request_id {
                return Ok(wsv1::CreateScheduleResponse {
                    conflict_token: token_bytes(1),
                });
            }
            return Err(already_started(
                &format!("schedule {:?} is already registered", r.schedule_id),
                "",
                "",
            ));
        }
        let now = now_ns();
        let mut s = Sched {
            ns: r.namespace.clone(),
            id: r.schedule_id.clone(),
            schedule,
            info: Default::default(),
            st: ipb::InternalState {
                namespace: r.namespace.clone(),
                namespace_id: ns_id,
                schedule_id: r.schedule_id.clone(),
                conflict_token: 1,
                last_processed_time: Some(ns_ts(now)),
                ..Default::default()
            },
            memo: r.memo.filter(|m| !m.fields.is_empty()),
            sa: r.search_attributes.filter(|a| !a.indexed_fields.is_empty()),
            closed: false,
            request_id: r.request_id,
            created_ns: now,
            closed_ns: 0,
            cspec: None,
            wake_ns: 0,
            watching: None,
        };
        s.ensure_fields();
        s.compile_spec();
        s.info.create_time = Some(ns_ts(now));
        self.iterate(&mut s, now, r.initial_patch, None);
        self.save_sched(s)?;
        Ok(wsv1::CreateScheduleResponse {
            conflict_token: token_bytes(1),
        })
    }

    fn sched_not_found(&self, ns: &str, id: &str) -> Status {
        let key = (ns.to_string(), id.to_string());
        if self.schedules.contains_key(&key) {
            wf_completed_error()
        } else {
            wf_not_found(&format!("{WORKFLOW_ID_PREFIX}{id}"), "")
        }
    }

    pub fn describe_schedule(&mut self, ns: &str, id: &str) -> R<wsv1::DescribeScheduleResponse> {
        self.ns_id(ns)?;
        let key = (ns.to_string(), id.to_string());
        let Some(s) = self.schedules.get(&key) else {
            return Err(wf_not_found(&format!("{WORKFLOW_ID_PREFIX}{id}"), ""));
        };
        if s.closed {
            return Err(not_found("schedule not found"));
        }
        let mut info = s.info.clone();
        info.future_action_times = s.future_action_times(FUTURE_ACTIONS);
        info.buffer_size = s.st.buffered_starts.len() as i64;
        let mut schedule = s.schedule.clone();
        if let Some(spec) = schedule.spec.as_mut() {
            clean_spec(spec);
        }
        let resp = wsv1::DescribeScheduleResponse {
            schedule: Some(schedule),
            info: None,
            memo: s.clean_memo(),
            search_attributes: s.clean_search_attributes(),
            conflict_token: token_bytes(s.st.conflict_token),
        };
        let running = std::mem::take(&mut info.running_workflows);
        let before = running.len();
        for ex in running {
            let cur = self.current.get(&(ns.to_string(), ex.workflow_id.clone())).cloned();
            let still = cur
                .and_then(|rid| self.run_view(&(ns.to_string(), rid)))
                .is_some_and(|(_, first, close)| close.is_none() && first == ex.run_id);
            if still {
                info.running_workflows.push(ex);
            }
        }
        if info.running_workflows.len() < before {
            // Some have closed: have the scheduler refresh (the Go frontend signals it to).
            if let Some(s) = self.schedules.get_mut(&key) {
                s.st.need_refresh = true;
                s.wake_ns = now_ns();
                self.schedule_notify.notify_one();
            }
        }
        Ok(wsv1::DescribeScheduleResponse {
            info: Some(info),
            ..resp
        })
    }

    pub fn update_schedule(&mut self, r: wsv1::UpdateScheduleRequest) -> R<()> {
        if r.request_id.len() > MAX_ID_LENGTH {
            return Err(invalid("RequestId length exceeds limit."));
        }
        let mut schedule = r.schedule.unwrap_or_default();
        if let Some(w) = start_action_mut(&mut schedule) {
            validate_start_workflow(w)?;
        }
        validate_overlap_policies(Some(&schedule), None)?;
        canonicalize_schedule(&mut schedule)?;
        if start_action_of(&schedule).is_none() {
            return Err(invalid("Only StartWorkflow action is supported for schedules"));
        }
        let size = r.memo.as_ref().map(|m| m.encoded_len()).unwrap_or(0)
            + start_action_of(&schedule)
                .and_then(|w| w.input.as_ref())
                .map(|i| i.encoded_len())
                .unwrap_or(0);
        if size > BLOB_SIZE_LIMIT {
            return Err(invalid("Blob data size exceeds limit."));
        }
        self.ns_id(&r.namespace)?;
        if r.memo.is_some() {
            return Err(Status::failed_precondition(
                "memo updates are not supported on workflow-backed schedules",
            ));
        }
        let Some(mut s) = self.take_open_sched(&r.namespace, &r.schedule_id) else {
            return Err(self.sched_not_found(&r.namespace, &r.schedule_id));
        };
        let conflict_token = if r.conflict_token.len() >= 8 {
            i64::from_be_bytes(r.conflict_token[..8].try_into().unwrap_or_default())
        } else {
            0
        };
        let req = ipb::FullUpdateRequest {
            schedule: Some(schedule),
            conflict_token,
            search_attributes: r.search_attributes,
        };
        self.iterate(&mut s, now_ns(), None, Some(req));
        self.save_sched(s)
    }

    pub fn patch_schedule(&mut self, r: wsv1::PatchScheduleRequest) -> R<()> {
        let Some(mut patch) = r.patch else {
            return Err(invalid("Patch is not set on request."));
        };
        if r.request_id.len() > MAX_ID_LENGTH {
            return Err(invalid("RequestId length exceeds limit."));
        }
        if patch.pause.len() > NOTES_SIZE_LIMIT || patch.unpause.len() > NOTES_SIZE_LIMIT {
            return Err(invalid("Schedule notes exceeds limit."));
        }
        validate_overlap_policies(None, Some(&patch))?;
        validate_patch_timestamps(Some(&patch))?;
        if patch.time_skipping_config.is_some() {
            return Err(Status::permission_denied(
                "schedule time skipping is not enabled for the namespace",
            ));
        }
        let now = now_ns();
        if let Some(t) = patch.trigger_immediately.as_mut()
            && t.scheduled_time.is_none()
        {
            t.scheduled_time = Some(ns_ts(now));
        }
        if patch.encoded_len() > BLOB_SIZE_LIMIT {
            return Err(invalid("Blob data size exceeds limit."));
        }
        self.ns_id(&r.namespace)?;
        let Some(mut s) = self.take_open_sched(&r.namespace, &r.schedule_id) else {
            return Err(self.sched_not_found(&r.namespace, &r.schedule_id));
        };
        self.iterate(&mut s, now, Some(patch), None);
        self.save_sched(s)
    }

    pub fn delete_schedule(&mut self, ns: &str, id: &str) -> R<()> {
        self.ns_id(ns)?;
        let Some(mut s) = self.take_open_sched(ns, id) else {
            return Err(self.sched_not_found(ns, id));
        };
        s.closed = true;
        s.closed_ns = now_ns();
        s.wake_ns = 0;
        s.watching = None;
        self.save_sched(s)
    }

    pub fn list_schedule_matching_times(
        &mut self,
        r: &wsv1::ListScheduleMatchingTimesRequest,
    ) -> R<wsv1::ListScheduleMatchingTimesResponse> {
        for (t, name) in [(&r.start_time, "start time"), (&r.end_time, "end time")] {
            if let Some(t) = t
                && let Err(e) = super::schedule_spec::check_timestamp(t)
            {
                return Err(invalid(format!(
                    "Invalid schedule: {name} is not a valid timestamp: {e}"
                )));
            }
        }
        self.ns_id(&r.namespace)?;
        let key = (r.namespace.clone(), r.schedule_id.clone());
        // A deleted schedule still answers (the Go server queries its closed workflow).
        let Some(s) = self.schedules.get(&key) else {
            return Err(self.sched_not_found(&r.namespace, &r.schedule_id));
        };
        let (Some(start), Some(end)) = (r.start_time, r.end_time) else {
            return Err(query_failed("missing or invalid query"));
        };
        if s.cspec.is_none() {
            return Err(query_failed(&format!(
                "invalid schedule: {}",
                s.info.invalid_schedule_error
            )));
        }
        let end = ts_ns(&Some(end));
        let mut t = ts_ns(&Some(start));
        let mut out = vec![];
        for _ in 0..MAX_MATCHING_TIMES {
            let n = s.next_time(t);
            if n.limit_hit {
                return Err(query_failed(
                    "the schedule calendar specification has too many exclusions. Please modify the specification.",
                ));
            }
            t = n.next;
            if t == 0 || t > end {
                break;
            }
            out.push(ns_ts(t));
        }
        Ok(wsv1::ListScheduleMatchingTimesResponse { start_time: out })
    }

    fn matching_schedules(&self, ns: &str, query: &str) -> R<Vec<&Sched>> {
        let filter = parse_schedule_query(query)?;
        let mut v: Vec<&Sched> = self
            .schedules
            .values()
            .filter(|s| s.ns == ns && !s.closed && filter.matches(s))
            .collect();
        v.sort_by(|a, b| b.created_ns.cmp(&a.created_ns).then_with(|| a.id.cmp(&b.id)));
        Ok(v)
    }

    pub fn list_schedules(&mut self, r: &wsv1::ListSchedulesRequest) -> R<wsv1::ListSchedulesResponse> {
        self.ns_id(&r.namespace)?;
        let size = if r.maximum_page_size <= 0 || r.maximum_page_size > LIST_MAX_PAGE_SIZE {
            LIST_MAX_PAGE_SIZE
        } else {
            r.maximum_page_size
        } as usize;
        let offset = if r.next_page_token.is_empty() {
            0
        } else {
            serde_json::from_slice::<usize>(&r.next_page_token).map_err(|_| invalid("Invalid NextPageToken."))?
        };
        let all = self.matching_schedules(&r.namespace, &r.query)?;
        let page: Vec<_> = all.iter().skip(offset).take(size).collect();
        let more = offset + page.len() < all.len();
        Ok(wsv1::ListSchedulesResponse {
            schedules: page
                .into_iter()
                .map(|s| sched_pb::ScheduleListEntry {
                    schedule_id: s.id.clone(),
                    memo: s.clean_memo(),
                    search_attributes: s.clean_search_attributes(),
                    info: Some(s.list_info()),
                })
                .collect(),
            next_page_token: if more {
                serde_json::to_vec(&(offset + size)).unwrap_or_default()
            } else {
                vec![]
            },
        })
    }

    pub fn count_schedules(&mut self, r: &wsv1::CountSchedulesRequest) -> R<wsv1::CountSchedulesResponse> {
        self.ns_id(&r.namespace)?;
        let n = self.matching_schedules(&r.namespace, &r.query)?.len();
        Ok(wsv1::CountSchedulesResponse {
            count: n as i64,
            groups: vec![],
        })
    }
}

fn query_failed(msg: &str) -> Status {
    status_with_detail(
        tonic::Code::InvalidArgument,
        msg,
        "temporal.api.errordetails.v1.QueryFailedFailure",
        &errordetails::QueryFailedFailure::default(),
    )
}

fn start_action_of(s: &sched_pb::Schedule) -> Option<&workflow_pb::NewWorkflowExecutionInfo> {
    match s.action.as_ref()?.action.as_ref()? {
        sched_pb::schedule_action::Action::StartWorkflow(w) => Some(w),
    }
}

fn start_action_mut(s: &mut sched_pb::Schedule) -> Option<&mut workflow_pb::NewWorkflowExecutionInfo> {
    match s.action.as_mut()?.action.as_mut()? {
        sched_pb::schedule_action::Action::StartWorkflow(w) => Some(w),
    }
}

fn check_workflow_id(wid: &str) -> R<()> {
    if wid.is_empty() {
        return Err(invalid("WorkflowId is not set on request."));
    }
    if wid.len() > MAX_ID_LENGTH {
        return Err(invalid(format!(
            "WorkflowId exceeds maximum allowed length ({}/{MAX_ID_LENGTH})",
            wid.len()
        )));
    }
    Ok(())
}

/// Go's validateStartWorkflowArgsForSchedule.
fn validate_start_workflow(w: &mut workflow_pb::NewWorkflowExecutionInfo) -> R<()> {
    check_workflow_id(&format!("{}-2009-11-10T23:00:00Z", w.workflow_id))?;
    let wtype = w.workflow_type.as_ref().map(|t| t.name.as_str()).unwrap_or("");
    if wtype.is_empty() {
        return Err(invalid("WorkflowType is not set on request."));
    }
    if wtype.len() > MAX_ID_LENGTH {
        return Err(invalid("WorkflowType length exceeds limit."));
    }
    let Some(tq) = w.task_queue.as_mut() else {
        return Err(invalid("taskQueue is not set"));
    };
    if tq.kind == enums::TaskQueueKind::Unspecified as i32 {
        tq.kind = enums::TaskQueueKind::Normal as i32;
    }
    if tq.name.is_empty() {
        return Err(invalid("missing task queue name"));
    }
    if tq.name.len() > MAX_ID_LENGTH {
        return Err(invalid("taskQueue length exceeds limit"));
    }
    if tq.name.starts_with("/_sys/") {
        return Err(invalid("task queue name cannot start with reserved prefix /_sys/"));
    }
    if tq.name.starts_with("temporal-sys-per-ns-tq") {
        return Err(invalid(format!(
            "cannot use internal per-namespace task queue:{}",
            tq.name
        )));
    }
    for (d, what) in [
        (&w.workflow_execution_timeout, "WorkflowExecutionTimeoutSeconds"),
        (&w.workflow_run_timeout, "WorkflowRunTimeoutSeconds"),
        (&w.workflow_task_timeout, "WorkflowTaskTimeoutSeconds"),
    ] {
        if let Some(d) = d
            && (d.seconds < 0 || d.nanos < 0)
        {
            return Err(invalid(format!(
                "An invalid {what} is set on request. cause: negative duration"
            )));
        }
    }
    if !w.cron_schedule.is_empty() {
        return Err(invalid("Scheduled workflow must not contain CronSchedule"));
    }
    let reuse = w.workflow_id_reuse_policy;
    if reuse != enums::WorkflowIdReusePolicy::Unspecified as i32
        && reuse != enums::WorkflowIdReusePolicy::AllowDuplicate as i32
    {
        return Err(invalid("Scheduled workflow must not contain WorkflowIDReusePolicy"));
    }
    Ok(())
}

fn overlap_policy_ok(p: i32, field: &str) -> R<()> {
    if OP::try_from(p).is_err() {
        return Err(invalid(format!(
            "Invalid schedule: {field} has unsupported overlap policy {p}"
        )));
    }
    Ok(())
}

fn validate_overlap_policies(s: Option<&sched_pb::Schedule>, p: Option<&sched_pb::SchedulePatch>) -> R<()> {
    if let Some(s) = s {
        overlap_policy_ok(
            s.policies.as_ref().map(|p| p.overlap_policy).unwrap_or(0),
            "schedule policies",
        )?;
    }
    let Some(p) = p else { return Ok(()) };
    if let Some(t) = &p.trigger_immediately {
        overlap_policy_ok(t.overlap_policy, "trigger immediately request")?;
    }
    for (i, b) in p.backfill_request.iter().enumerate() {
        overlap_policy_ok(b.overlap_policy, &format!("backfill request {i}"))?;
    }
    Ok(())
}

fn validate_patch_timestamps(p: Option<&sched_pb::SchedulePatch>) -> R<()> {
    let Some(p) = p else { return Ok(()) };
    let check = |t: &Option<prost_types::Timestamp>, field: String| -> R<()> {
        if let Some(t) = t
            && let Err(e) = super::schedule_spec::check_timestamp(t)
        {
            return Err(invalid(format!(
                "Invalid schedule: {field} is not a valid timestamp: {e}"
            )));
        }
        Ok(())
    };
    if let Some(t) = &p.trigger_immediately {
        check(&t.scheduled_time, "trigger immediately request scheduled time".into())?;
    }
    for (i, b) in p.backfill_request.iter().enumerate() {
        check(&b.start_time, format!("backfill request {i} start time"))?;
        check(&b.end_time, format!("backfill request {i} end time"))?;
    }
    Ok(())
}

/// Go's canonicalizeScheduleSpec: validate, then store the spec in canonical form.
fn canonicalize_schedule(s: &mut sched_pb::Schedule) -> R<()> {
    let spec = s.spec.get_or_insert_default();
    if s.state.as_ref().is_some_and(|st| st.remaining_actions < 0) {
        return Err(invalid("Invalid schedule: remaining actions cannot be negative"));
    }
    if let Err((is_duration, e)) = super::schedule_spec::check_proto_validity(spec) {
        return Err(invalid(if is_duration {
            format!("Invalid schedule spec: {e}")
        } else {
            format!("Invalid schedule: {e}")
        }));
    }
    let c = CompiledSpec::new(spec).map_err(|e| invalid(format!("Invalid schedule spec: {e}")))?;
    *spec = c.spec;
    Ok(())
}

// ---------- list queries ----------

/// A schedule list filter: `ScheduleId` and `TemporalSchedulePaused` compared with `=` or `!=`,
/// combined with AND, OR and parentheses.
#[derive(Debug)]
enum SchedFilter {
    All,
    Cond(String, bool, String), // field, equal, value
    And(Box<SchedFilter>, Box<SchedFilter>),
    Or(Box<SchedFilter>, Box<SchedFilter>),
}

impl SchedFilter {
    fn matches(&self, s: &Sched) -> bool {
        match self {
            SchedFilter::All => true,
            SchedFilter::Cond(field, eq, value) => {
                let actual = match field.as_str() {
                    "ScheduleId" => s.id.clone(),
                    "TemporalSchedulePaused" => s.paused().to_string(),
                    _ => return false,
                };
                (actual == *value) == *eq
            }
            SchedFilter::And(a, b) => a.matches(s) && b.matches(s),
            SchedFilter::Or(a, b) => a.matches(s) || b.matches(s),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
enum Tok {
    Word(String),
    Str(String),
    Op(String),
    Open,
    Close,
}

/// Go parses list queries as `select * from table1 where <query>` and reports syntax errors at
/// a position in that statement.
const QUERY_PREFIX_LEN: usize = "select * from table1 where ".len();

fn syntax_error(at: usize) -> Status {
    invalid(format!(
        "invalid query: malformed SQL query: syntax error at position {}",
        QUERY_PREFIX_LEN + at + 1
    ))
}

fn tokenize(q: &str) -> R<Vec<(Tok, usize)>> {
    let mut out = vec![];
    let cs: Vec<char> = q.chars().collect();
    let mut i = 0;
    while i < cs.len() {
        let c = cs[i];
        if c.is_whitespace() {
            i += 1;
        } else if c == '(' || c == ')' {
            out.push((if c == '(' { Tok::Open } else { Tok::Close }, i + 1));
            i += 1;
        } else if c == '\'' || c == '"' {
            let mut j = i + 1;
            let mut v = String::new();
            while j < cs.len() && cs[j] != c {
                v.push(cs[j]);
                j += 1;
            }
            if j >= cs.len() {
                return Err(syntax_error(cs.len()));
            }
            out.push((Tok::Str(v), j + 1));
            i = j + 1;
        } else if c == '=' {
            out.push((Tok::Op("=".into()), i + 1));
            i += 1;
        } else if c == '!' && cs.get(i + 1) == Some(&'=') {
            out.push((Tok::Op("!=".into()), i + 2));
            i += 2;
        } else if c.is_alphanumeric() || c == '_' || c == '`' {
            let mut j = i;
            let mut v = String::new();
            while j < cs.len() && (cs[j].is_alphanumeric() || cs[j] == '_' || cs[j] == '`') {
                if cs[j] != '`' {
                    v.push(cs[j]);
                }
                j += 1;
            }
            out.push((Tok::Word(v), j));
            i = j;
        } else {
            return Err(syntax_error(i + 1));
        }
    }
    Ok(out)
}

struct QParser {
    toks: Vec<Tok>,
    ends: Vec<usize>,
    pos: usize,
    q: String,
}

impl QParser {
    fn peek_word(&self, w: &str) -> bool {
        matches!(self.toks.get(self.pos), Some(Tok::Word(x)) if x.eq_ignore_ascii_case(w))
    }

    /// A syntax error at the token the parser stands on (or the end of the query).
    fn bad(&self) -> Status {
        let at = if self.pos < self.ends.len() {
            self.ends[self.pos]
        } else {
            self.q.chars().count()
        };
        syntax_error(at)
    }

    fn or(&mut self) -> R<SchedFilter> {
        let mut l = self.and()?;
        while self.peek_word("or") {
            self.pos += 1;
            l = SchedFilter::Or(Box::new(l), Box::new(self.and()?));
        }
        Ok(l)
    }

    fn and(&mut self) -> R<SchedFilter> {
        let mut l = self.atom()?;
        while self.peek_word("and") {
            self.pos += 1;
            l = SchedFilter::And(Box::new(l), Box::new(self.atom()?));
        }
        Ok(l)
    }

    fn atom(&mut self) -> R<SchedFilter> {
        match self.toks.get(self.pos).cloned() {
            Some(Tok::Open) => {
                self.pos += 1;
                let f = self.or()?;
                if self.toks.get(self.pos) != Some(&Tok::Close) {
                    return Err(self.bad());
                }
                self.pos += 1;
                Ok(f)
            }
            Some(Tok::Word(field)) => {
                self.pos += 1;
                let Some(Tok::Op(op)) = self.toks.get(self.pos).cloned() else {
                    return Err(self.bad());
                };
                self.pos += 1;
                let Some(value) = self.toks.get(self.pos).cloned() else {
                    return Err(self.bad());
                };
                self.pos += 1;
                if is_reserved_search_attribute(&field) && field != "TemporalSchedulePaused" {
                    return Err(invalid(format!(
                        "invalid query filter for schedules: cannot filter on {field:?}"
                    )));
                }
                let value = match (field.as_str(), value) {
                    ("ScheduleId", Tok::Str(v)) => v,
                    ("TemporalSchedulePaused", Tok::Word(v) | Tok::Str(v))
                        if v.eq_ignore_ascii_case("true") || v.eq_ignore_ascii_case("false") =>
                    {
                        v.to_lowercase()
                    }
                    ("ScheduleId" | "TemporalSchedulePaused", _) => {
                        return Err(invalid(format!("invalid query: unsupported value in {:?}", self.q)));
                    }
                    _ => {
                        return Err(invalid(format!("invalid query: invalid search attribute: {field}")));
                    }
                };
                Ok(SchedFilter::Cond(field, op == "=", value))
            }
            _ => Err(self.bad()),
        }
    }
}

fn parse_schedule_query(q: &str) -> R<SchedFilter> {
    if q.trim().is_empty() {
        return Ok(SchedFilter::All);
    }
    let (toks, ends) = tokenize(q)?.into_iter().unzip();
    let mut p = QParser {
        toks,
        ends,
        pos: 0,
        q: q.to_string(),
    };
    let f = p.or()?;
    if p.pos != p.toks.len() {
        return Err(p.bad());
    }
    Ok(f)
}

fn is_reserved_search_attribute(name: &str) -> bool {
    const SYSTEM: &[&str] = &[
        "WorkflowId",
        "RunId",
        "WorkflowType",
        "StartTime",
        "ExecutionTime",
        "CloseTime",
        "ExecutionStatus",
        "TaskQueue",
        "HistoryLength",
        "ExecutionDuration",
        "StateTransitionCount",
        "HistorySizeBytes",
        "ParentWorkflowId",
        "ParentRunId",
        "RootWorkflowId",
        "RootRunId",
        "BinaryChecksums",
        "BuildIds",
        "BatcherNamespace",
        "BatcherUser",
        "NamespaceId",
        "MemoEncoding",
        "Memo",
        "VisibilityTaskKey",
    ];
    SYSTEM.contains(&name) || name.starts_with("Temporal")
}

impl Engine {
    /// The schedule loop: runs due schedules, then sleeps until the next one is due or a
    /// schedule changes.
    pub async fn run_schedules(self: Arc<Engine>) {
        loop {
            let (next, notify) = {
                let mut g = self.lock();
                let next = g.schedule_tick();
                let _ = g.commit();
                (next, g.schedule_notify.clone())
            };
            let fut = notify.notified();
            match next {
                Some(at) => {
                    let wait = (at - now_ms()).max(0);
                    let _ = tokio::time::timeout(std_dur(wait), fut).await;
                }
                None => fut.await,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buffer_policies() {
        let b = |p: OP| ipb::BufferedStart {
            overlap_policy: p as i32,
            ..Default::default()
        };
        let resolve = |p: i32| OP::try_from(p).unwrap_or(OP::Skip);
        let a = process_buffer_starts(&[b(OP::BufferOne), b(OP::BufferOne), b(OP::BufferOne)], true, resolve);
        assert_eq!((a.new_buffer.len(), a.overlap_skipped), (1, 2));
        let a = process_buffer_starts(&[b(OP::Skip), b(OP::Skip)], false, resolve);
        assert!(a.non_overlapping.is_some());
        assert_eq!(a.overlap_skipped, 1);
        let a = process_buffer_starts(&[b(OP::TerminateOther)], true, resolve);
        assert!(a.need_terminate && a.new_buffer.len() == 1);
    }

    fn create_req(id: &str, paused: bool) -> wsv1::CreateScheduleRequest {
        wsv1::CreateScheduleRequest {
            namespace: "default".into(),
            schedule_id: id.into(),
            request_id: new_id(),
            schedule: Some(sched_pb::Schedule {
                spec: Some(sched_pb::ScheduleSpec {
                    interval: vec![sched_pb::IntervalSpec {
                        interval: Some(ns_dur(3600 * SEC)),
                        phase: None,
                    }],
                    ..Default::default()
                }),
                action: Some(sched_pb::ScheduleAction {
                    action: Some(sched_pb::schedule_action::Action::StartWorkflow(
                        workflow_pb::NewWorkflowExecutionInfo {
                            workflow_id: "w".into(),
                            workflow_type: Some(common::WorkflowType { name: "T".into() }),
                            task_queue: Some(taskqueue::TaskQueue {
                                name: "q".into(),
                                ..Default::default()
                            }),
                            ..Default::default()
                        },
                    )),
                }),
                state: Some(sched_pb::ScheduleState {
                    paused,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[test]
    fn schedules_and_their_runs_are_saved_together_and_purged_after_retention() {
        let engine = Engine::open(crate::store::Store::open(":memory:").unwrap()).unwrap();
        // A trigger at creation starts a run; the schedule row and the run commit together.
        engine
            .op(|i| {
                let mut r = create_req("s1", true);
                r.initial_patch = Some(sched_pb::SchedulePatch {
                    trigger_immediately: Some(sched_pb::TriggerImmediatelyRequest::default()),
                    ..Default::default()
                });
                i.create_schedule(r)
            })
            .unwrap();
        let mut g = engine.lock();
        let rows = g.store.load_schedules().unwrap();
        assert_eq!(rows.len(), 1);
        let rec = SchedRecord::decode(rows[0].2.as_slice()).unwrap();
        let started = &rec.args.unwrap().info.unwrap().recent_actions[0];
        let wid = started.start_workflow_result.as_ref().unwrap().workflow_id.clone();
        assert!(g.current.contains_key(&("default".to_string(), wid)));
        // Deleted: kept (closed) until the namespace retention passes, then removed everywhere.
        g.delete_schedule("default", "s1").unwrap();
        g.commit().unwrap();
        assert!(g.schedule_tick().is_some(), "a purge should be pending");
        assert!(g.schedules.contains_key(&("default".into(), "s1".into())));
        let retention = g.retention_of("default");
        g.schedules.get_mut(&("default".into(), "s1".into())).unwrap().closed_ns -= retention + SEC;
        g.schedule_tick();
        g.commit().unwrap();
        assert!(!g.schedules.contains_key(&("default".into(), "s1".into())));
        assert!(g.store.load_schedules().unwrap().is_empty());
        assert!(
            g.describe_schedule("default", "s1")
                .unwrap_err()
                .message()
                .contains("workflow not found")
        );
    }

    #[test]
    fn queries() {
        assert!(matches!(parse_schedule_query("").unwrap(), SchedFilter::All));
        let f = parse_schedule_query("ScheduleId = 'a b' AND TemporalSchedulePaused = true").unwrap();
        let SchedFilter::And(a, _) = f else {
            panic!("not an and")
        };
        assert!(matches!(*a, SchedFilter::Cond(_, true, ref v) if v == "a b"));
        assert!(
            parse_schedule_query("(ScheduleId = 'a' OR ScheduleId = 'b') AND TemporalSchedulePaused = false").is_ok()
        );
        assert!(
            parse_schedule_query("WorkflowType = 'x'")
                .unwrap_err()
                .message()
                .contains("cannot filter on")
        );
    }
}
