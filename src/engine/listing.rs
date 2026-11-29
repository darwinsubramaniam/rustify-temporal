//! Listing, counting and searching runs, as the Go server's SQL visibility store does: every
//! run has a visibility record (written when the run is saved), and queries in the Go
//! visibility query language select records (see [`super::vquery`]).

use prost::Message;
use serde_json::{Map, Value};

use super::sadefs::{self, Aliases};
use super::vquery;
use super::*;
use crate::store::{PageToken, VisRow};

/// The Go server's default visibility page size limit.
pub const MAX_PAGE_SIZE: i32 = 1000;
/// The Go server's default page size limit for archived visibility queries.
pub const MAX_ARCHIVED_PAGE_SIZE: i32 = 10000;

fn now_ns() -> i128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as i128)
        .unwrap_or(0)
}

fn sql_time(ms: i64) -> String {
    sadefs::format_sql_time(ms as i128 * 1_000_000, 9)
}

fn ts_from_sql(s: &str) -> Option<prost_types::Timestamp> {
    sadefs::parse_sql_time_ms(s).map(ts_from_ms)
}

/// The search attribute JSON of a run, by store field name.
pub fn search_attributes_json(sa: Option<&common::SearchAttributes>, aliases: &Aliases) -> Option<String> {
    let sa = sa?;
    let mut m = Map::new();
    for (name, p) in &sa.indexed_fields {
        if sadefs::is_system(name) {
            continue;
        }
        let field = if sadefs::is_predefined(name) {
            name.clone()
        } else {
            match aliases.alias_to_field.get(name) {
                Some(f) => f.clone(),
                None => continue,
            }
        };
        let Some(t) = sadefs::field_type(&field) else { continue };
        if let Some(v) = sadefs::decode_for_store(p, t) {
            if let Value::Array(items) = &v {
                let folded = items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(|s| Value::String(sadefs::fold(s)));
                m.insert(sadefs::folded_key(&field), Value::Array(folded.collect()));
            }
            m.insert(field, v);
        }
    }
    if m.is_empty() {
        None
    } else {
        Some(Value::Object(m).to_string())
    }
}

/// Search attribute payloads of a stored record, by the names the namespace knows them by.
fn stored_fields(json: &str, aliases: &Aliases) -> HashMap<String, common::Payload> {
    let mut fields = HashMap::new();
    let Ok(Value::Object(m)) = serde_json::from_str::<Value>(json) else {
        return fields;
    };
    for (field, v) in m {
        let Some(t) = sadefs::field_type(&field) else { continue };
        let name = if sadefs::is_mappable(&field) {
            match aliases.field_to_alias.get(&field) {
                Some(a) => a.clone(),
                None => continue,
            }
        } else {
            field.clone()
        };
        fields.insert(name, sadefs::encode_from_store(&v, t));
    }
    fields
}

/// Go's `%v` of a JSON value decoded into `interface{}`.
fn go_v_json(v: &Value) -> String {
    match v {
        Value::Null => "<nil>".into(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => vquery::convert::go_float(n.as_f64().unwrap_or(0.0)),
        Value::String(s) => s.clone(),
        Value::Array(a) => format!("[{}]", a.iter().map(go_v_json).collect::<Vec<_>>().join(" ")),
        Value::Object(m) => {
            let mut keys: Vec<&String> = m.keys().collect();
            keys.sort();
            let items: Vec<String> = keys.iter().map(|k| format!("{k}:{}", go_v_json(&m[*k]))).collect();
            format!("map[{}]", items.join(" "))
        }
    }
}

/// Whether a payload decodes as a search attribute value of type `t` (null means "remove").
fn valid_value(p: &common::Payload, t: enums::IndexedValueType) -> bool {
    use enums::IndexedValueType as T;
    if p.metadata.get("encoding").is_some_and(|e| e == b"binary/null") {
        return true;
    }
    let Ok(v) = serde_json::from_slice::<Value>(&p.data) else {
        return false;
    };
    let one = |v: &Value| match t {
        T::Keyword | T::Text => v.is_string(),
        T::Int => v.is_i64(),
        T::Double => v.is_number(),
        T::Bool => v.is_boolean(),
        T::Datetime => v.as_str().is_some_and(|s| sadefs::parse_rfc3339(s).is_some()),
        _ => false,
    };
    match (&v, t) {
        (Value::Null, _) => true,
        (Value::Array(a), T::KeywordList) => a.iter().all(Value::is_string),
        (_, T::KeywordList) => false,
        (Value::Array(a), _) => a.len() <= 1 && a.iter().all(one),
        _ => one(&v),
    }
}

/// Record the worker's build id in the `BuildIds` search attribute when a workflow task
/// completes, as the Go server does for unversioned workers (`unversioned`, then
/// `unversioned:<build id>` for each build id seen). Says whether it changed anything.
pub fn track_build_ids(s: &mut crate::state::ExecState, stamp: Option<&common::WorkerVersionStamp>) -> bool {
    if stamp.is_some_and(|st| st.use_versioning) {
        return false; // worker versioning isn't supported
    }
    let existing: Vec<String> = s
        .search_attributes
        .as_ref()
        .and_then(|sa| sa.indexed_fields.get("BuildIds"))
        .and_then(|p| serde_json::from_slice::<Vec<String>>(&p.data).ok())
        .unwrap_or_default();
    let build = match stamp {
        Some(st) if st.build_id.is_empty() => "unversioned".to_string(),
        Some(st) => format!("unversioned:{}", st.build_id),
        None => String::new(),
    };
    let mut values = vec!["unversioned".to_string()];
    let mut found = false;
    for e in &existing {
        found |= *e == build;
        if e != "unversioned" && !e.starts_with("assigned:") && !e.starts_with("pinned:") {
            values.push(e.clone());
        }
    }
    if !found && !build.is_empty() {
        values.push(build);
    }
    if values == existing {
        return false;
    }
    // Oldest build ids go first when the value outgrows the size limit (the sentinel stays).
    loop {
        let v = Value::from(values.clone());
        let p = sadefs::encode_value(&v, enums::IndexedValueType::KeywordList);
        if values.len() <= 1 || p.data.len() <= 2 * 1024 {
            s.search_attributes
                .get_or_insert_with(Default::default)
                .indexed_fields
                .insert("BuildIds".to_string(), p);
            return true;
        }
        values.remove(1);
    }
}

/// Why search attributes were refused: an alias the namespace doesn't map (reported as is by
/// every caller), or a value the validator refuses (which commands report with context).
pub enum SaError {
    Unmapped(String),
    Invalid(String),
}

impl SaError {
    pub fn message(self) -> String {
        match self {
            SaError::Unmapped(m) | SaError::Invalid(m) => m,
        }
    }
}

/// Aliases of a namespace, with the alias map they were built from.
pub struct CachedAliases {
    source: HashMap<String, String>,
    aliases: Arc<Aliases>,
}

/// The root of a run's chain of runs: its parent's root for a child (kept in the parent info
/// since roots are recorded at child start), the run itself for a top-level run.
pub fn root_of(s: &crate::state::ExecState) -> (String, String) {
    match &s.parent {
        Some(p) if !p.root_workflow_id.is_empty() => (p.root_workflow_id.clone(), p.root_run_id.clone()),
        Some(p) => (p.workflow_id.clone(), p.run_id.clone()),
        None => (s.workflow_id.clone(), s.run_id.clone()),
    }
}

impl Inner {
    /// Check search attributes the way the Go server does: aliases must be mapped in the
    /// namespace, system attributes can't be set, values must match their type, and the Go size
    /// limits apply.
    pub fn check_search_attributes(&self, ns: &str, sa: Option<&common::SearchAttributes>) -> Result<(), SaError> {
        let Some(sa) = sa.filter(|s| !s.indexed_fields.is_empty()) else {
            return Ok(());
        };
        let aliases = self.ns_aliases(ns);
        let mut fields = Vec::new();
        for (name, p) in &sa.indexed_fields {
            let field = if sadefs::is_mappable(name) {
                aliases.alias_to_field.get(name).cloned().ok_or_else(|| {
                    SaError::Unmapped(format!(
                        "Namespace {ns} has no mapping defined for search attribute {name}"
                    ))
                })?
            } else {
                name.clone()
            };
            fields.push((name, field, p));
        }
        let invalid = |m: String| Err(SaError::Invalid(m));
        if fields.len() > 100 {
            return invalid(format!(
                "number of search attributes {} exceeds limit 100",
                fields.len()
            ));
        }
        const WHITELIST: &[&str] = &[
            "TemporalChangeVersion",
            "BinaryChecksums",
            "BuildIds",
            "BatcherNamespace",
            "BatcherUser",
            "TemporalScheduledStartTime",
            "TemporalScheduledById",
            "TemporalSchedulePaused",
            "TemporalNamespaceDivision",
            "TemporalPauseInfo",
            "TemporalReportedProblems",
        ];
        for (alias, field, p) in &fields {
            if sadefs::is_system(field) || (sadefs::is_predefined(field) && !WHITELIST.contains(&field.as_str())) {
                return invalid(format!("{field} attribute can't be set in SearchAttributes"));
            }
            let Some(t) = sadefs::field_type(field) else {
                return invalid(format!("search attribute {alias} is not defined"));
            };
            if !valid_value(p, t) {
                let shown = serde_json::from_slice::<Value>(&p.data)
                    .map(|v| go_v_json(&v))
                    .unwrap_or_else(|_| format!("value from <{p:?}>"));
                return invalid(format!(
                    "invalid value for search attribute {alias} of type {}: {shown}",
                    sadefs::type_name(t)
                ));
            }
        }
        for (alias, _, p) in &fields {
            if p.data.len() > 2 * 1024 {
                return invalid(format!(
                    "search attribute {alias} value size {} exceeds size limit {}",
                    p.data.len(),
                    2 * 1024
                ));
            }
        }
        let total = sa.encoded_len();
        if total > 40 * 1024 {
            return invalid(format!(
                "total size of search attributes {total} exceeds size limit {}",
                40 * 1024
            ));
        }
        Ok(())
    }

    /// [`Inner::check_search_attributes`] for requests: refusals are InvalidArgument.
    pub fn validate_search_attributes(&self, ns: &str, sa: Option<&common::SearchAttributes>) -> R<()> {
        self.check_search_attributes(ns, sa).map_err(|e| invalid(e.message()))
    }

    /// The search attributes of a workflow task's commands, checked as the Go server's command
    /// handler does; the first refusal fails the task with `BadSearchAttributes`.
    pub fn check_command_search_attributes(&self, ex: &Execution, cmds: &[command::Command]) -> Option<String> {
        use command::command::Attributes as C;
        for c in cmds {
            let res = match &c.attributes {
                Some(C::UpsertWorkflowSearchAttributesCommandAttributes(a)) => match &a.search_attributes {
                    None => Err(SaError::Invalid(
                        "SearchAttributes is not set on UpsertWorkflowSearchAttributesCommand.".into(),
                    )),
                    Some(sa) if sa.indexed_fields.is_empty() => Err(SaError::Invalid(
                        "IndexedFields is not set on UpsertWorkflowSearchAttributesCommand.".into(),
                    )),
                    Some(sa) => self.check_search_attributes(&ex.s.namespace, Some(sa)),
                },
                Some(C::ContinueAsNewWorkflowExecutionCommandAttributes(a)) => {
                    self.check_search_attributes(&ex.s.namespace, a.search_attributes.as_ref()).map_err(|e| match e {
                        SaError::Invalid(m) => {
                            let wtype = a
                                .workflow_type
                                .as_ref()
                                .map(|t| t.name.clone())
                                .filter(|n| !n.is_empty())
                                .unwrap_or_else(|| ex.s.workflow_type.clone());
                            let tq = a
                                .task_queue
                                .as_ref()
                                .map(|t| t.name.clone())
                                .filter(|n| !n.is_empty())
                                .unwrap_or_else(|| ex.s.task_queue.clone());
                            SaError::Invalid(format!(
                                "invalid SearchAttributes on ContinueAsNewWorkflowExecutionCommand: {m}. WorkflowType={wtype} TaskQueue=name:\"{tq}\" kind:TASK_QUEUE_KIND_NORMAL"
                            ))
                        }
                        other => other,
                    })
                }
                Some(C::StartChildWorkflowExecutionCommandAttributes(a)) => {
                    let target = if a.namespace.is_empty() { &ex.s.namespace } else { &a.namespace };
                    self.check_search_attributes(target, a.search_attributes.as_ref()).map_err(|e| match e {
                        SaError::Invalid(m) => SaError::Invalid(format!(
                            "invalid SearchAttributes on StartChildWorkflowCommand: {m}. WorkflowId={} WorkflowType={} Namespace={}",
                            a.workflow_id,
                            a.workflow_type.as_ref().map(|t| t.name.as_str()).unwrap_or(""),
                            a.namespace
                        )),
                        other => other,
                    })
                }
                None if c.command_type == enums::CommandType::UpsertWorkflowSearchAttributes as i32 => {
                    Err(SaError::Invalid(
                        "UpsertWorkflowSearchAttributesCommandAttributes is not set on UpsertWorkflowSearchAttributesCommand."
                            .into(),
                    ))
                }
                _ => Ok(()),
            };
            if let Err(e) = res {
                return Some(e.message());
            }
        }
        None
    }

    /// A namespace's custom search attribute aliases (cached until the namespace's aliases change).
    pub fn ns_aliases(&self, ns: &str) -> Arc<Aliases> {
        let source = self
            .namespaces
            .get(ns)
            .and_then(|n| n.desc.config.as_ref())
            .map(|c| &c.custom_search_attribute_aliases);
        let Some(source) = source.filter(|s| !s.is_empty()) else {
            return Arc::default();
        };
        let mut cache = self.alias_cache.borrow_mut();
        if let Some(c) = cache.get(ns).filter(|c| &c.source == source) {
            return c.aliases.clone();
        }
        let aliases = Arc::new(Aliases::new(source));
        cache.insert(
            ns.to_string(),
            CachedAliases {
                source: source.clone(),
                aliases: aliases.clone(),
            },
        );
        aliases
    }

    /// The visibility record of a run.
    fn vis_row(&self, s: &crate::state::ExecState) -> VisRow {
        let exec_ms = s.execution_ms.max(s.start_ms);
        let closed = !s.is_open();
        let (root_workflow_id, root_run_id) = match &s.parent {
            // Saved before roots were kept in the parent info: the parent's record knows it.
            Some(p) if p.root_workflow_id.is_empty() => {
                let ns = if p.namespace.is_empty() {
                    &s.namespace
                } else {
                    &p.namespace
                };
                match self.store.visibility_root(ns, &p.run_id) {
                    Ok(Some(root)) => root,
                    _ => root_of(s),
                }
            }
            _ => root_of(s),
        };
        VisRow {
            namespace: s.namespace.clone(),
            run_id: s.run_id.clone(),
            workflow_id: s.workflow_id.clone(),
            workflow_type: s.workflow_type.clone(),
            task_queue: s.task_queue.clone(),
            status: s.status,
            start_time: sql_time(s.start_ms),
            execution_time: sql_time(exec_ms),
            close_time: closed.then(|| sql_time(s.close_ms)),
            history_length: closed.then_some(s.next_event_id - 1),
            history_size_bytes: closed.then_some(s.history_size),
            execution_duration: closed.then_some((s.close_ms - exec_ms).max(0) * 1_000_000),
            state_transition_count: closed.then_some(s.transitions),
            parent_workflow_id: s.parent.as_ref().map(|p| p.workflow_id.clone()),
            parent_run_id: s.parent.as_ref().map(|p| p.run_id.clone()),
            root_workflow_id,
            root_run_id,
            search_attributes: search_attributes_json(s.search_attributes.as_ref(), &self.ns_aliases(&s.namespace)),
            memo: s.memo.as_ref().map(|m| m.encode_to_vec()).unwrap_or_default(),
        }
    }

    /// Have the visibility records of runs about to be saved, where something they show may
    /// have changed, written in the same transaction.
    pub fn stage_visibility<'a>(&mut self, keys: impl IntoIterator<Item = &'a Key>) {
        let mut rows = Vec::new();
        let mut built = Vec::new();
        for k in keys {
            if let Some(ex) = self.execs.get(k).filter(|ex| ex.vis_dirty) {
                rows.push(self.vis_row(&ex.s));
                built.push(k.clone());
            }
        }
        for k in built {
            if let Some(ex) = self.execs.get_mut(&k) {
                ex.vis_dirty = false;
            }
        }
        self.store.stage_visibility(rows);
    }

    /// At start-up: refresh the records of open runs (their search attributes may have changed
    /// just before a crash), then give runs whose record is missing (a database from before
    /// visibility records) or behind a fresh one, a thousand at a time, from their saved state
    /// only. A run that can't be read is logged and skipped.
    pub fn backfill_visibility(&mut self) -> anyhow::Result<()> {
        let open: Vec<VisRow> = self.execs.values().map(|ex| self.vis_row(&ex.s)).collect();
        if let Err(e) = self.store.save_visibility(&open) {
            tracing::error!("refreshing visibility records failed: {e:#}");
        }
        let mut after: Option<Key> = None;
        let mut written = 0;
        loop {
            let batch = match self.store.runs_without_visibility(after.as_ref(), 1000) {
                Ok(b) => b,
                Err(e) => {
                    tracing::error!("looking for runs without visibility records failed: {e:#}");
                    break;
                }
            };
            let Some((last, _)) = batch.last() else { break };
            after = Some(last.clone());
            let full = batch.len() == 1000;
            let mut rows = Vec::new();
            for (key, state) in batch {
                match state {
                    Ok(s) => rows.push(self.vis_row(&s)),
                    Err(e) => tracing::error!("run {key:?} can't be read, no visibility record: {e:#}"),
                }
            }
            written += rows.len();
            if let Err(e) = self.store.save_visibility(&rows) {
                tracing::error!("writing {} visibility records failed: {e:#}", rows.len());
            }
            if !full {
                break;
            }
        }
        if written > 0 {
            tracing::info!("wrote visibility records for {written} runs");
        }
        Ok(())
    }
}

/// A visibility record as the list APIs answer it.
fn vis_info(row: VisRow, aliases: &Aliases) -> workflow_pb::WorkflowExecutionInfo {
    let start = ts_from_sql(&row.start_time);
    let mut exec_time = ts_from_sql(&row.execution_time);
    if exec_time.as_ref().is_none_or(|t| t.seconds <= 0 && t.nanos == 0) {
        exec_time = start;
    }
    // Always present, possibly empty, as the Go server answers.
    let search_attributes = Some(common::SearchAttributes {
        indexed_fields: row
            .search_attributes
            .as_deref()
            .map(|j| stored_fields(j, aliases))
            .unwrap_or_default(),
    });
    let open = row.status == enums::WorkflowExecutionStatus::Running as i32
        || row.status == enums::WorkflowExecutionStatus::Paused as i32;
    let mut info = workflow_pb::WorkflowExecutionInfo {
        execution: Some(common::WorkflowExecution {
            workflow_id: row.workflow_id,
            run_id: row.run_id,
        }),
        r#type: Some(common::WorkflowType {
            name: row.workflow_type,
        }),
        start_time: start,
        execution_time: exec_time,
        memo: Some(common::Memo::decode(row.memo.as_slice()).unwrap_or_default()),
        search_attributes,
        task_queue: row.task_queue,
        status: row.status,
        root_execution: Some(common::WorkflowExecution {
            workflow_id: row.root_workflow_id,
            run_id: row.root_run_id,
        }),
        ..Default::default()
    };
    if let Some(pw) = row.parent_workflow_id.filter(|w| !w.is_empty()) {
        info.parent_execution = Some(common::WorkflowExecution {
            workflow_id: pw,
            run_id: row.parent_run_id.unwrap_or_default(),
        });
    }
    if !open {
        info.close_time = Some(row.close_time.as_deref().and_then(ts_from_sql).unwrap_or_default());
        info.execution_duration = Some(dur_from_ns(row.execution_duration.unwrap_or(0)));
        info.history_length = row.history_length.unwrap_or(0);
        info.history_size_bytes = row.history_size_bytes.unwrap_or(0);
        info.state_transition_count = row.state_transition_count.unwrap_or(0);
    }
    info
}

/// Go's time range (years 1 to 9999), which a page token's query time must be in.
const MIN_QUERY_TIME_NS: i128 = -62_135_596_800 * 1_000_000_000;
const MAX_QUERY_TIME_NS: i128 = 253_402_300_799 * 1_000_000_000;

impl Engine {
    /// Check the namespace, make sure every change is saved, and take its aliases: the only part
    /// of a visibility read that needs the lock.
    fn visibility_snapshot(&self, ns: &str) -> R<Arc<Aliases>> {
        let mut g = self.lock();
        g.ns_id(ns)?;
        g.commit()?;
        Ok(g.ns_aliases(ns))
    }

    /// A visibility read, on the read-only connection when there is one.
    fn read_visibility<T>(&self, f: impl FnOnce(&rusqlite::Connection) -> anyhow::Result<T>) -> anyhow::Result<T> {
        match &self.vis_reader {
            Some(r) => r.with(f),
            None => self.lock().store.read_visibility(f),
        }
    }

    /// One page of runs matching a visibility query (`ListWorkflowExecutions`).
    pub fn list_runs(
        &self,
        ns: &str,
        query: &str,
        page_size: i32,
        token: &[u8],
    ) -> R<(Vec<workflow_pb::WorkflowExecutionInfo>, Vec<u8>)> {
        let aliases = self.visibility_snapshot(ns)?;
        let size = if page_size <= 0 || page_size > MAX_PAGE_SIZE {
            MAX_PAGE_SIZE
        } else {
            page_size
        } as i64;
        let tok: Option<PageToken> = if token.is_empty() {
            None
        } else {
            let t: PageToken = serde_json::from_slice(token).map_err(|e| json_error(token, e))?;
            if !(MIN_QUERY_TIME_NS..=MAX_QUERY_TIME_NS).contains(&t.query_time) {
                return Err(Status::unknown("parsing time: year outside of range [0,9999]"));
            }
            Some(t)
        };
        let query_time = tok.as_ref().map(|t| t.query_time).unwrap_or_else(now_ns);
        let c = vquery::compile(query, &aliases, query_time)?;
        let rows = self
            .read_visibility(|conn| crate::store::visibility_page(conn, ns, &c.where_sql, size, tok.as_ref()))
            .map_err(|e| Status::unavailable(format!("ListWorkflowExecutions operation failed: {e}")))?;
        let next = match rows.last() {
            Some(last) if rows.len() as i64 == size => {
                serde_json::to_vec(&page_token(last, query_time)).unwrap_or_default()
            }
            _ => vec![],
        };
        Ok((rows.into_iter().map(|r| vis_info(r, &aliases)).collect(), next))
    }

    /// How many runs match a visibility query, optionally grouped (`CountWorkflowExecutions`).
    pub fn count_runs(&self, ns: &str, query: &str) -> R<wsv1::CountWorkflowExecutionsResponse> {
        let aliases = self.visibility_snapshot(ns)?;
        let c = vquery::compile(query, &aliases, now_ns())?;
        let failed = |e: anyhow::Error| Status::unavailable(format!("CountWorkflowExecutions operation failed: {e}"));
        let Some(group) = c.group_by else {
            let count = self
                .read_visibility(|conn| crate::store::visibility_count(conn, ns, &c.where_sql))
                .map_err(failed)?;
            return Ok(wsv1::CountWorkflowExecutionsResponse { count, groups: vec![] });
        };
        let col = sadefs::column_sql(&group.field);
        let rows = self
            .read_visibility(|conn| crate::store::visibility_count_groups(conn, ns, &c.where_sql, &col))
            .map_err(failed)?;
        let mut resp = wsv1::CountWorkflowExecutionsResponse::default();
        for (v, n) in rows {
            use rusqlite::types::Value as Sql;
            let value = match (&v, group.field.as_str()) {
                (Sql::Integer(i), sadefs::EXECUTION_STATUS) => Value::String(
                    vquery::convert::status_name(*i)
                        .map(String::from)
                        .unwrap_or_else(|| i.to_string()),
                ),
                (Sql::Null, _) => Value::String(String::new()),
                (Sql::Text(s), _) => Value::String(s.clone()),
                (Sql::Integer(i), _) => Value::from(*i),
                (Sql::Real(f), _) => Value::from(*f),
                (Sql::Blob(_), _) => Value::Null,
            };
            resp.groups
                .push(wsv1::count_workflow_executions_response::AggregationGroup {
                    group_values: vec![sadefs::encode_value(&value, group.ty)],
                    count: n,
                });
            resp.count += n;
        }
        Ok(resp)
    }

    /// Every run matching a visibility query, as (workflow id, run id), newest first — for
    /// operations that act on a selection of runs. Doesn't hold the engine lock while reading.
    #[allow(dead_code)] // for batch operations
    pub fn select_runs(&self, ns: &str, query: &str) -> R<Vec<(String, String)>> {
        let aliases = self.visibility_snapshot(ns)?;
        let c = vquery::compile(query, &aliases, now_ns())?;
        let mut out = Vec::new();
        let mut after: Option<PageToken> = None;
        loop {
            let rows = self
                .read_visibility(|conn| {
                    crate::store::visibility_page(conn, ns, &c.where_sql, MAX_PAGE_SIZE as i64, after.as_ref())
                })
                .map_err(internal)?;
            let full = rows.len() == MAX_PAGE_SIZE as usize;
            if let Some(last) = rows.last() {
                after = Some(page_token(last, 0));
            }
            out.extend(rows.into_iter().map(|r| (r.workflow_id, r.run_id)));
            if !full {
                return Ok(out);
            }
        }
    }
}

fn page_token(last: &VisRow, query_time: i128) -> PageToken {
    PageToken {
        close_time: last
            .close_time
            .clone()
            .unwrap_or_else(|| sadefs::MAX_SQL_TIME.to_string()),
        start_time: last.start_time.clone(),
        run_id: last.run_id.clone(),
        query_time,
    }
}

/// What Go's JSON decoder says about a token that isn't one.
fn json_error(b: &[u8], e: serde_json::Error) -> Status {
    let first = b.iter().find(|c| !c.is_ascii_whitespace());
    match first {
        Some(c) if !matches!(c, b'{' | b'[' | b'"' | b'-' | b'0'..=b'9' | b't' | b'f' | b'n') => Status::unknown(
            format!("invalid character '{}' looking for beginning of value", *c as char),
        ),
        _ => Status::unknown(e.to_string()),
    }
}

fn dur_from_ns(ns: i64) -> prost_types::Duration {
    prost_types::Duration {
        seconds: ns.div_euclid(1_000_000_000),
        nanos: ns.rem_euclid(1_000_000_000) as i32,
    }
}

/// Go's `time.RFC3339Nano` text of a timestamp, as the Go frontend writes time filters.
fn rfc3339(ts: &prost_types::Timestamp) -> String {
    sadefs::format_rfc3339(ts.seconds as i128 * 1_000_000_000 + ts.nanos as i128, 0)
}

/// Seconds of Go's zero time (year 1), which time filters treat as unset.
const GO_ZERO_SECONDS: i64 = -62_135_596_800;

fn time_filter(field: &str, f: &Option<crate::proto::temporal::api::filter::v1::StartTimeFilter>) -> R<Option<String>> {
    let set = |t: &Option<prost_types::Timestamp>| (*t).filter(|t| !(t.seconds == GO_ZERO_SECONDS && t.nanos == 0));
    let (earliest, latest) = match f {
        Some(f) => (set(&f.earliest_time), set(&f.latest_time)),
        None => (None, None),
    };
    Ok(match (earliest, latest) {
        (Some(e), Some(l)) => {
            if (e.seconds, e.nanos) > (l.seconds, l.nanos) {
                return Err(invalid(
                    "EarliestTime in StartTimeFilter should not be larger than LatestTime.",
                ));
            }
            Some(format!("{field} BETWEEN '{}' AND '{}'", rfc3339(&e), rfc3339(&l)))
        }
        (Some(e), None) => Some(format!("{field} >= '{}'", rfc3339(&e))),
        (None, Some(l)) => Some(format!("{field} <= '{}'", rfc3339(&l))),
        (None, None) => None,
    })
}

/// The query `ListOpenWorkflowExecutions` stands for.
pub fn open_query(r: &wsv1::ListOpenWorkflowExecutionsRequest) -> R<String> {
    use wsv1::list_open_workflow_executions_request::Filters;
    let mut q = vec!["ExecutionStatus = 'Running'".to_string()];
    q.extend(time_filter("StartTime", &r.start_time_filter)?);
    match &r.filters {
        Some(Filters::ExecutionFilter(f)) => q.push(format!("WorkflowId = '{}'", f.workflow_id)),
        Some(Filters::TypeFilter(f)) => q.push(format!("WorkflowType = '{}'", f.name)),
        None => {}
    }
    Ok(q.join(" AND "))
}

/// The query `ListClosedWorkflowExecutions` stands for.
pub fn closed_query(r: &wsv1::ListClosedWorkflowExecutionsRequest) -> R<String> {
    use wsv1::list_closed_workflow_executions_request::Filters;
    let mut q = vec!["ExecutionStatus != 'Running'".to_string()];
    q.extend(time_filter("CloseTime", &r.start_time_filter)?);
    match &r.filters {
        Some(Filters::ExecutionFilter(f)) => q.push(format!("WorkflowId = '{}'", f.workflow_id)),
        Some(Filters::TypeFilter(f)) => q.push(format!("WorkflowType = '{}'", f.name)),
        Some(Filters::StatusFilter(f)) => {
            if f.status == enums::WorkflowExecutionStatus::Unspecified as i32
                || f.status == enums::WorkflowExecutionStatus::Running as i32
            {
                return Err(invalid("StatusFilter must be specified and must be not Running."));
            }
            let name = vquery::convert::status_name(f.status as i64)
                .map(String::from)
                .unwrap_or_else(|| f.status.to_string());
            q.push(format!("ExecutionStatus = '{name}'"));
        }
        None => {}
    }
    Ok(q.join(" AND "))
}

/// Every search attribute the store knows (`GetSearchAttributes`).
pub fn search_attribute_keys() -> HashMap<String, i32> {
    sadefs::all_types().into_iter().map(|(k, t)| (k, t as i32)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::Store;

    fn start(eng: &Engine, wid: &str, sa: Option<common::SearchAttributes>) {
        eng.op(|i| {
            i.start_workflow(wsv1::StartWorkflowExecutionRequest {
                namespace: "ns".into(),
                workflow_id: wid.into(),
                workflow_type: Some(common::WorkflowType { name: "T".into() }),
                task_queue: Some(taskqueue::TaskQueue {
                    name: "q".into(),
                    ..Default::default()
                }),
                request_id: new_id(),
                search_attributes: sa,
                ..Default::default()
            })
        })
        .unwrap();
    }

    fn ids(eng: &Engine, q: &str) -> Vec<String> {
        let (rows, _) = eng.list_runs("ns", q, 0, &[]).unwrap();
        rows.into_iter().map(|r| r.execution.unwrap().workflow_id).collect()
    }

    #[test]
    fn records_survive_a_restart_and_old_databases_are_backfilled() {
        let path = std::env::temp_dir().join(format!("rustify-vis-{}.db", new_id()));
        let path = path.to_string_lossy().to_string();
        {
            let eng = Engine::open(Store::open(&path).unwrap()).unwrap();
            eng.op(|i| {
                i.register_namespace(wsv1::RegisterNamespaceRequest {
                    namespace: "ns".into(),
                    workflow_execution_retention_period: Some(dur_from_ms(86_400_000)),
                    ..Default::default()
                })
            })
            .unwrap();
            eng.op(|i| {
                i.update_namespace(wsv1::UpdateNamespaceRequest {
                    namespace: "ns".into(),
                    config: Some(namespace_pb::NamespaceConfig {
                        custom_search_attribute_aliases: [("Keyword01".to_string(), "Color".to_string())].into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                })
                .map(|_| ())
            })
            .unwrap();
            let p = sadefs::encode_value(&Value::from("red"), enums::IndexedValueType::Keyword);
            start(
                &eng,
                "w1",
                Some(common::SearchAttributes {
                    indexed_fields: [("Color".to_string(), p)].into(),
                }),
            );
            start(&eng, "w2", None);
            assert_eq!(ids(&eng, "Color = 'red'"), vec!["w1"]);
        }
        let eng = Engine::open(Store::open(&path).unwrap()).unwrap();
        assert_eq!(ids(&eng, "Color = 'red'"), vec!["w1"]);
        assert_eq!(ids(&eng, "WorkflowType = 'T'"), vec!["w2", "w1"]);
        let c = eng.count_runs("ns", "GROUP BY ExecutionStatus").unwrap();
        assert_eq!((c.count, c.groups.len()), (2, 1));
        drop(eng);
        // A database written before the visibility table existed.
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch("DELETE FROM executions_visibility; DELETE FROM executions_visibility_fts_text;")
            .unwrap();
        let eng = Engine::open(Store::open(&path).unwrap()).unwrap();
        assert_eq!(ids(&eng, "WorkflowType = 'T'"), vec!["w2", "w1"]);
        assert_eq!(ids(&eng, "Keyword01 = 'red'"), vec!["w1"]);
        drop(eng);
        // A record left behind by a crash between saving a run and its record.
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch("UPDATE executions_visibility SET status = 2, close_time = '2020-01-01 00:00:00+00:00'")
            .unwrap();
        let eng = Engine::open(Store::open(&path).unwrap()).unwrap();
        assert_eq!(
            ids(&eng, "ExecutionStatus = 'Running' AND CloseTime IS NULL"),
            vec!["w2", "w1"]
        );
        // A forged page token with an impossible query time.
        let tok = br#"{"CloseTime":"x","StartTime":"y","RunID":"z","QueryTime":1000000000000000000000000000}"#;
        assert_eq!(
            eng.list_runs("ns", "", 1, tok).unwrap_err().code(),
            tonic::Code::Unknown
        );
        assert_eq!(
            eng.count_runs("ns", "CustomDoubleField = 1e999").unwrap_err().message(),
            "invalid query: invalid search attribute: CustomDoubleField"
        );
        assert_eq!(
            eng.count_runs("ns", "Double01 = 1e999").unwrap_err().message(),
            "invalid query: invalid expression: unable to parse value \"1e999\""
        );
        drop(eng);
        // A run whose state can't be read doesn't stop the server starting.
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch(
                "DELETE FROM executions_visibility;
                 INSERT INTO executions SELECT namespace, 'broken', workflow_id, workflow_type, task_queue, 2,
                    start_ms, close_ms, x'ffffffff', info FROM executions LIMIT 1;",
            )
            .unwrap();
        let eng = Engine::open(Store::open(&path).unwrap()).unwrap();
        assert_eq!(ids(&eng, "WorkflowType = 'T'"), vec!["w2", "w1"]);
        drop(eng);
        for ext in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{path}{ext}"));
        }
    }
}
