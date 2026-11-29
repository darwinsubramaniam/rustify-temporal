//! Listing, counting and searching runs, as the Go server's SQL visibility store does: every
//! run has a visibility record (written when the run is saved), and queries in the Go
//! visibility query language select records (see [`super::vquery`]).

use prost::Message;
use serde_json::{Map, Value};

use super::sadefs::{self, Aliases};
use super::vquery::{self, Compiled};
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
/// `unversioned:<build id>` for each build id seen).
pub fn track_build_ids(s: &mut crate::state::ExecState, stamp: Option<&common::WorkerVersionStamp>) {
    if stamp.is_some_and(|st| st.use_versioning) {
        return; // worker versioning isn't supported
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
        return;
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
            return;
        }
        values.remove(1);
    }
}

impl Inner {
    /// Check the search attributes of a new run the way the Go frontend does: aliases must be
    /// mapped in the namespace, system attributes can't be set, values must match their type,
    /// and the Go size limits apply.
    pub fn validate_search_attributes(&self, ns: &str, sa: Option<&common::SearchAttributes>) -> R<()> {
        let Some(sa) = sa.filter(|s| !s.indexed_fields.is_empty()) else {
            return Ok(());
        };
        let aliases = self.ns_aliases(ns);
        let mut fields = Vec::new();
        for (name, p) in &sa.indexed_fields {
            let field = if sadefs::is_mappable(name) {
                aliases.alias_to_field.get(name).cloned().ok_or_else(|| {
                    invalid(format!(
                        "Namespace {ns} has no mapping defined for search attribute {name}"
                    ))
                })?
            } else {
                name.clone()
            };
            fields.push((name, field, p));
        }
        if fields.len() > 100 {
            return Err(invalid(format!(
                "number of search attributes {} exceeds limit 100",
                fields.len()
            )));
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
                return Err(invalid(format!("{field} attribute can't be set in SearchAttributes")));
            }
            let Some(t) = sadefs::field_type(field) else {
                return Err(invalid(format!("search attribute {alias} is not defined")));
            };
            if !valid_value(p, t) {
                let shown = serde_json::from_slice::<Value>(&p.data)
                    .map(|v| go_v_json(&v))
                    .unwrap_or_else(|_| format!("value from <{p:?}>"));
                return Err(invalid(format!(
                    "invalid value for search attribute {alias} of type {}: {shown}",
                    sadefs::type_name(t)
                )));
            }
        }
        for (alias, _, p) in &fields {
            if p.data.len() > 2 * 1024 {
                return Err(invalid(format!(
                    "search attribute {alias} value size {} exceeds size limit {}",
                    p.data.len(),
                    2 * 1024
                )));
            }
        }
        let total = sa.encoded_len();
        if total > 40 * 1024 {
            return Err(invalid(format!(
                "total size of search attributes {total} exceeds size limit {}",
                40 * 1024
            )));
        }
        Ok(())
    }

    /// A namespace's custom search attribute aliases.
    pub fn ns_aliases(&self, ns: &str) -> Aliases {
        self.namespaces
            .get(ns)
            .and_then(|n| n.desc.config.as_ref())
            .map(|c| Aliases::new(&c.custom_search_attribute_aliases))
            .unwrap_or_default()
    }

    /// The visibility record of a run.
    fn vis_row(&self, ex: &Execution) -> VisRow {
        let s = &ex.s;
        let exec_ms = s.execution_ms.max(s.start_ms);
        let closed = !s.is_open();
        let (root_workflow_id, root_run_id) = match &s.parent {
            Some(p) => {
                let ns = if p.namespace.is_empty() {
                    &s.namespace
                } else {
                    &p.namespace
                };
                match self.store.visibility_root(ns, &p.run_id) {
                    Ok(Some(root)) => root,
                    _ => (p.workflow_id.clone(), p.run_id.clone()),
                }
            }
            None => (s.workflow_id.clone(), s.run_id.clone()),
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

    /// The visibility records of runs.
    fn vis_rows<'a>(&self, keys: impl IntoIterator<Item = &'a Key>) -> Vec<VisRow> {
        keys.into_iter()
            .filter_map(|k| self.execs.get(k))
            .map(|ex| self.vis_row(ex))
            .collect()
    }

    /// Have the visibility records of runs about to be saved written in the same transaction.
    pub fn stage_visibility<'a>(&mut self, keys: impl IntoIterator<Item = &'a Key>) {
        let rows = self.vis_rows(keys);
        self.store.stage_visibility(rows);
    }

    /// Write the visibility records of runs now.
    pub fn record_visibility<'a>(&mut self, keys: impl IntoIterator<Item = &'a Key>) {
        let rows = self.vis_rows(keys);
        if let Err(e) = self.store.save_visibility(&rows) {
            tracing::error!("saving visibility records failed: {e:#}");
        }
    }

    /// At start-up: give runs whose record is missing or behind a fresh one, and refresh the
    /// records of open runs (their search attributes may have changed just before a crash).
    pub fn backfill_visibility(&mut self) -> anyhow::Result<()> {
        let open: Vec<Key> = self.execs.keys().cloned().collect();
        self.record_visibility(open.iter());
        let mut loaded = Vec::new();
        for k in self.store.runs_without_visibility()? {
            if self
                .ensure_loaded(&k)
                .map_err(|e| anyhow::anyhow!(e.message().to_string()))?
            {
                loaded.push(k);
            }
        }
        if loaded.is_empty() {
            return Ok(());
        }
        // Parents first, so children find their root.
        loaded.sort_by_key(|k| (self.execs[k].s.parent.is_some(), self.execs[k].s.start_ms));
        for k in &loaded {
            let row = self.vis_row(&self.execs[k]);
            self.store.save_visibility(&[row])?;
            if !self.execs[k].s.is_open() {
                self.execs.remove(k);
            }
        }
        tracing::info!("wrote visibility records for {} runs", loaded.len());
        Ok(())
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

    /// Compile a visibility query for a namespace.
    pub fn compile_query(&self, ns: &str, query: &str, now_ns: i128) -> R<Compiled> {
        vquery::compile(query, &self.ns_aliases(ns), now_ns)
    }

    /// One page of runs matching a visibility query (`ListWorkflowExecutions`).
    pub fn list(
        &mut self,
        ns: &str,
        query: &str,
        page_size: i32,
        token: &[u8],
    ) -> R<(Vec<workflow_pb::WorkflowExecutionInfo>, Vec<u8>)> {
        self.ns_id(ns)?;
        let size = if page_size <= 0 || page_size > MAX_PAGE_SIZE {
            MAX_PAGE_SIZE
        } else {
            page_size
        } as i64;
        let tok: Option<PageToken> = if token.is_empty() {
            None
        } else {
            Some(serde_json::from_slice(token).map_err(|e| json_error(token, e))?)
        };
        let query_time = tok.as_ref().map(|t| t.query_time).unwrap_or_else(now_ns);
        let c = self.compile_query(ns, query, query_time)?;
        // Make sure in-memory changes are recorded.
        self.commit()?;
        let rows = self
            .store
            .visibility_page(ns, &c.where_sql, size, tok.as_ref())
            .map_err(|e| Status::unavailable(format!("ListWorkflowExecutions operation failed: {e}")))?;
        let next = match rows.last() {
            Some(last) if rows.len() as i64 == size => serde_json::to_vec(&PageToken {
                close_time: last
                    .close_time
                    .clone()
                    .unwrap_or_else(|| sadefs::MAX_SQL_TIME.to_string()),
                start_time: last.start_time.clone(),
                run_id: last.run_id.clone(),
                query_time,
            })
            .unwrap_or_default(),
            _ => vec![],
        };
        let aliases = self.ns_aliases(ns);
        Ok((rows.into_iter().map(|r| Inner::vis_info(r, &aliases)).collect(), next))
    }

    /// How many runs match a visibility query, optionally grouped (`CountWorkflowExecutions`).
    pub fn count(&mut self, ns: &str, query: &str) -> R<wsv1::CountWorkflowExecutionsResponse> {
        self.ns_id(ns)?;
        let c = self.compile_query(ns, query, now_ns())?;
        self.commit()?;
        let failed = |e: anyhow::Error| Status::unavailable(format!("CountWorkflowExecutions operation failed: {e}"));
        let Some(group) = c.group_by else {
            let count = self.store.visibility_count(ns, &c.where_sql).map_err(failed)?;
            return Ok(wsv1::CountWorkflowExecutionsResponse { count, groups: vec![] });
        };
        let rows = self
            .store
            .visibility_count_groups(ns, &c.where_sql, &sadefs::column_sql(&group.field))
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
    /// operations that act on a selection of runs.
    #[allow(dead_code)] // for batch operations
    pub fn select_runs(&mut self, ns: &str, query: &str) -> R<Vec<(String, String)>> {
        self.ns_id(ns)?;
        let c = self.compile_query(ns, query, now_ns())?;
        self.commit()?;
        let mut out = Vec::new();
        let mut after: Option<PageToken> = None;
        loop {
            let rows = self
                .store
                .visibility_page(ns, &c.where_sql, MAX_PAGE_SIZE as i64, after.as_ref())
                .map_err(internal)?;
            let full = rows.len() == MAX_PAGE_SIZE as usize;
            if let Some(last) = rows.last() {
                after = Some(PageToken {
                    close_time: last
                        .close_time
                        .clone()
                        .unwrap_or_else(|| sadefs::MAX_SQL_TIME.to_string()),
                    start_time: last.start_time.clone(),
                    run_id: last.run_id.clone(),
                    query_time: 0,
                });
            }
            out.extend(rows.into_iter().map(|r| (r.workflow_id, r.run_id)));
            if !full {
                return Ok(out);
            }
        }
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
        let (rows, _) = eng.lock().list("ns", q, 0, &[]).unwrap();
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
        let c = eng.lock().count("ns", "GROUP BY ExecutionStatus").unwrap();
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
        for ext in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{path}{ext}"));
        }
    }
}
