//! The visibility table: one row per run, laid out like the Go server's SQLite
//! `executions_visibility` (timestamps as text, search attributes as JSON by field name, a
//! full-text table for Text fields), so visibility queries compiled by
//! [`crate::engine::vquery`] behave as they do there. Keyword lists are kept as JSON arrays with
//! a case-folded copy for matching, which gives the Go store's full-text matching of whole items
//! without a full-text index to maintain for every run.
//!
//! Records are written with the runs they describe (in [`Store::save`]); reads can go through a
//! [`VisReader`], a read-only connection of its own that doesn't wait for the engine.

use std::collections::HashMap;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::Mutex;

use anyhow::Result;
use rusqlite::{Connection, OpenFlags, OptionalExtension, Row, params};

use super::Store;
use crate::state::ExecState;

/// How Text fields (indexed in Go's `executions_visibility_fts_text`) appear as keys in the
/// search attribute JSON.
const TEXT_KEYS: &[&str] = &["\"Text01\":", "\"Text02\":", "\"Text03\":"];

/// One run's visibility record.
#[derive(Clone, Debug, Default, Hash, PartialEq)]
pub struct VisRow {
    pub namespace: String,
    pub run_id: String,
    pub workflow_id: String,
    pub workflow_type: String,
    pub task_queue: String,
    pub status: i32,
    pub start_time: String,
    pub execution_time: String,
    pub close_time: Option<String>,
    pub history_length: Option<i64>,
    pub history_size_bytes: Option<i64>,
    pub execution_duration: Option<i64>,
    pub state_transition_count: Option<i64>,
    pub parent_workflow_id: Option<String>,
    pub parent_run_id: Option<String>,
    pub root_workflow_id: String,
    pub root_run_id: String,
    /// JSON object of search attribute values by field name.
    pub search_attributes: Option<String>,
    /// The run's memo (encoded `Memo`).
    pub memo: Vec<u8>,
}

/// Where a page of a visibility listing ends (the Go SQL store's page token).
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub struct PageToken {
    #[serde(rename = "CloseTime")]
    pub close_time: String,
    #[serde(rename = "StartTime")]
    pub start_time: String,
    #[serde(rename = "RunID")]
    pub run_id: String,
    /// What NOW() stood for when the listing started (Unix nanoseconds).
    #[serde(rename = "QueryTime")]
    pub query_time: i128,
}

const SELECT_COLUMNS: &str = "SELECT namespace, run_id, workflow_id, workflow_type_name, task_queue, status, \
     start_time, execution_time, close_time, history_length, history_size_bytes, execution_duration, \
     state_transition_count, parent_workflow_id, parent_run_id, root_workflow_id, root_run_id, search_attributes, \
     memo FROM executions_visibility";

const UPSERT: &str = "INSERT INTO executions_visibility (namespace, run_id, workflow_id, workflow_type_name, \
     task_queue, status, start_time, execution_time, close_time, history_length, history_size_bytes, \
     execution_duration, state_transition_count, parent_workflow_id, parent_run_id, root_workflow_id, root_run_id, \
     search_attributes, memo)
     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19)
     ON CONFLICT(namespace, run_id) DO UPDATE SET workflow_id = excluded.workflow_id,
        workflow_type_name = excluded.workflow_type_name, task_queue = excluded.task_queue,
        status = excluded.status, start_time = excluded.start_time,
        execution_time = excluded.execution_time, close_time = excluded.close_time,
        history_length = excluded.history_length, history_size_bytes = excluded.history_size_bytes,
        execution_duration = excluded.execution_duration,
        state_transition_count = excluded.state_transition_count,
        parent_workflow_id = excluded.parent_workflow_id, parent_run_id = excluded.parent_run_id,
        root_workflow_id = excluded.root_workflow_id, root_run_id = excluded.root_run_id,
        search_attributes = excluded.search_attributes, memo = excluded.memo
     RETURNING rowid";

const TEXT_INSERT: &str = "INSERT INTO executions_visibility_fts_text (rowid, Text01, Text02, Text03)
     SELECT rowid, JSON_EXTRACT(search_attributes, '$.Text01'), JSON_EXTRACT(search_attributes, '$.Text02'),
        JSON_EXTRACT(search_attributes, '$.Text03')
     FROM executions_visibility WHERE rowid = ?1";
const TEXT_DELETE: &str = "DELETE FROM executions_visibility_fts_text WHERE rowid = ?1";
const TEXT_EXISTS: &str = "SELECT 1 FROM executions_visibility_fts_text WHERE rowid = ?1";

/// The listing order: open runs first (newest start first), then by close time.
const CLOSE_ORDER: &str = "COALESCE(close_time, '9999-12-31 23:59:59+00:00')";

pub fn create(conn: &Connection) -> Result<()> {
    let order = format!("({CLOSE_ORDER}) DESC, start_time DESC, run_id");
    let mut sql = String::from(
        "CREATE TABLE IF NOT EXISTS executions_visibility (
            namespace              TEXT NOT NULL,
            run_id                 TEXT NOT NULL,
            workflow_id            TEXT NOT NULL,
            workflow_type_name     TEXT NOT NULL,
            task_queue             TEXT NOT NULL DEFAULT '',
            status                 INTEGER NOT NULL,
            start_time             TEXT NOT NULL,
            execution_time         TEXT NOT NULL,
            close_time             TEXT NULL,
            history_length         INTEGER NULL,
            history_size_bytes     INTEGER NULL,
            execution_duration     INTEGER NULL,
            state_transition_count INTEGER NULL,
            parent_workflow_id     TEXT NULL,
            parent_run_id          TEXT NULL,
            root_workflow_id       TEXT NOT NULL DEFAULT '',
            root_run_id            TEXT NOT NULL DEFAULT '',
            search_attributes      TEXT NULL,
            memo                   BLOB NULL,
            PRIMARY KEY (namespace, run_id)
         );
         CREATE VIRTUAL TABLE IF NOT EXISTS executions_visibility_fts_text USING fts5 (
            Text01, Text02, Text03,
            tokenize=\"unicode61 remove_diacritics 2\"
         );",
    );
    // The listing order, and the columns most queries filter on, as the Go SQLite schema has them.
    sql.push_str(&format!(
        "CREATE INDEX IF NOT EXISTS executions_visibility_default ON executions_visibility (namespace, {order});"
    ));
    for col in ["workflow_id", "workflow_type_name", "status", "task_queue"] {
        sql.push_str(&format!(
            "CREATE INDEX IF NOT EXISTS executions_visibility_by_{col} ON executions_visibility (namespace, {col}, {order});"
        ));
    }
    conn.execute_batch(&sql)?;
    Ok(())
}

fn row_hash(r: &VisRow) -> u64 {
    let mut h = DefaultHasher::new();
    r.hash(&mut h);
    h.finish()
}

/// What was last written for a run: the record's hash, and whether it had Text values (in the
/// full-text table).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Seen {
    hash: u64,
    text: bool,
}

type RunKey = (String, String);

/// Whether a record's search attribute JSON has Text values (which go to the full-text table).
fn has_text(search_attributes: Option<&str>) -> bool {
    search_attributes.is_some_and(|j| TEXT_KEYS.iter().any(|k| j.contains(k)))
}

/// Write the records that changed since they were last written, in `tx`. Returns what to
/// remember about them once the transaction commits.
pub fn write_rows(
    tx: &rusqlite::Transaction<'_>,
    rows: &[VisRow],
    seen: &HashMap<RunKey, Seen>,
) -> Result<Vec<(RunKey, Option<Seen>)>> {
    let mut out = Vec::new();
    for r in rows {
        let key = (r.namespace.clone(), r.run_id.clone());
        let hash = row_hash(r);
        let prev = seen.get(&key).copied();
        if prev.is_some_and(|p| p.hash == hash) {
            continue;
        }
        let rowid: i64 = tx.prepare_cached(UPSERT)?.query_row(
            params![
                r.namespace,
                r.run_id,
                r.workflow_id,
                r.workflow_type,
                r.task_queue,
                r.status,
                r.start_time,
                r.execution_time,
                r.close_time,
                r.history_length,
                r.history_size_bytes,
                r.execution_duration,
                r.state_transition_count,
                r.parent_workflow_id,
                r.parent_run_id,
                r.root_workflow_id,
                r.root_run_id,
                r.search_attributes,
                r.memo,
            ],
            |x| x.get(0),
        )?;
        let text = has_text(r.search_attributes.as_deref());
        let had_text = match prev {
            Some(p) => p.text,
            // Not written by this process: look at the index (nothing there for a new run).
            None => tx.prepare_cached(TEXT_EXISTS)?.exists(params![rowid])?,
        };
        if had_text {
            tx.prepare_cached(TEXT_DELETE)?.execute(params![rowid])?;
        }
        if text {
            tx.prepare_cached(TEXT_INSERT)?.execute(params![rowid])?;
        }
        // Closed runs rarely change again: don't keep their hash around.
        let remember = r.close_time.is_none().then_some(Seen { hash, text });
        out.push((key, remember));
    }
    Ok(out)
}

fn read_row(r: &Row<'_>) -> rusqlite::Result<VisRow> {
    Ok(VisRow {
        namespace: r.get(0)?,
        run_id: r.get(1)?,
        workflow_id: r.get(2)?,
        workflow_type: r.get(3)?,
        task_queue: r.get(4)?,
        status: r.get(5)?,
        start_time: r.get(6)?,
        execution_time: r.get(7)?,
        close_time: r.get(8)?,
        history_length: r.get(9)?,
        history_size_bytes: r.get(10)?,
        execution_duration: r.get(11)?,
        state_transition_count: r.get(12)?,
        parent_workflow_id: r.get(13)?,
        parent_run_id: r.get(14)?,
        root_workflow_id: r.get(15)?,
        root_run_id: r.get(16)?,
        search_attributes: r.get(17)?,
        memo: r.get::<_, Option<Vec<u8>>>(18)?.unwrap_or_default(),
    })
}

/// One page of runs matching `cond` (compiled by `vquery`), newest close time first, then
/// newest start time, then run id, continuing after `after`.
pub fn page(conn: &Connection, ns: &str, cond: &str, limit: i64, after: Option<&PageToken>) -> Result<Vec<VisRow>> {
    let mut sql = format!("{SELECT_COLUMNS} WHERE namespace = ?1 AND ({cond})");
    if after.is_some() {
        sql.push_str(&format!(
            " AND (({CLOSE_ORDER} = ?2 AND start_time = ?3 AND run_id > ?4) OR ({CLOSE_ORDER} = ?2 AND start_time < ?3) OR {CLOSE_ORDER} < ?2)"
        ));
    }
    sql.push_str(&format!(
        " ORDER BY {CLOSE_ORDER} DESC, start_time DESC, run_id LIMIT {limit}"
    ));
    let mut st = conn.prepare(&sql)?;
    let rows = match after {
        Some(t) => st.query_map(params![ns, t.close_time, t.start_time, t.run_id], read_row)?,
        None => st.query_map(params![ns], read_row)?,
    };
    Ok(rows.collect::<Result<Vec<_>, _>>()?)
}

/// How many runs match `cond`.
pub fn count(conn: &Connection, ns: &str, cond: &str) -> Result<i64> {
    let sql = format!("SELECT COUNT(*) FROM executions_visibility WHERE namespace = ?1 AND ({cond})");
    Ok(conn.query_row(&sql, params![ns], |r| r.get(0))?)
}

/// Counts of runs matching `cond`, grouped by the SQL expression `group`, in group order.
pub fn count_groups(
    conn: &Connection,
    ns: &str,
    cond: &str,
    group: &str,
) -> Result<Vec<(rusqlite::types::Value, i64)>> {
    let sql = format!(
        "SELECT {group}, COUNT(*) FROM executions_visibility WHERE namespace = ?1 AND ({cond}) GROUP BY {group} ORDER BY {group}"
    );
    let mut st = conn.prepare(&sql)?;
    let rows = st.query_map(params![ns], |r| Ok((r.get(0)?, r.get(1)?)))?;
    Ok(rows.collect::<Result<Vec<_>, _>>()?)
}

/// A read-only connection for visibility reads, which (with WAL) sees every committed write
/// without taking the engine's lock.
pub struct VisReader {
    conn: Mutex<Connection>,
}

impl VisReader {
    pub fn open(path: &str) -> Result<VisReader> {
        let conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX | OpenFlags::SQLITE_OPEN_URI,
        )?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        Ok(VisReader { conn: Mutex::new(conn) })
    }

    pub fn with<T>(&self, f: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        f(&conn)
    }
}

impl Store {
    /// A read-only connection to this store's database for visibility reads (none for an
    /// in-memory database, whose reads go through the store).
    pub fn visibility_reader(&self) -> Option<VisReader> {
        if self.path == ":memory:" {
            return None;
        }
        match VisReader::open(&self.path) {
            Ok(r) => Some(r),
            Err(e) => {
                tracing::warn!("no separate connection for visibility reads: {e:#}");
                None
            }
        }
    }

    /// Run a visibility read on the store's own connection.
    pub fn read_visibility<T>(&self, f: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        f(&self.conn)
    }

    /// Write visibility records in their own transaction; records that didn't change since
    /// they were last written are skipped.
    pub fn save_visibility(&mut self, rows: &[VisRow]) -> Result<()> {
        let tx = self.conn.transaction()?;
        let done = write_rows(&tx, rows, &self.vis_seen)?;
        tx.commit()?;
        self.remember_visibility(done);
        Ok(())
    }

    /// Visibility records to write with the next [`Store::save`], in the same transaction.
    pub fn stage_visibility(&mut self, rows: Vec<VisRow>) {
        self.vis_staged = rows;
    }

    pub(super) fn remember_visibility(&mut self, done: Vec<(RunKey, Option<Seen>)>) {
        for (key, seen) in done {
            match seen {
                Some(s) => self.vis_seen.insert(key, s),
                None => self.vis_seen.remove(&key),
            };
        }
    }

    /// Remove a run's visibility record.
    pub(super) fn delete_visibility(tx: &rusqlite::Transaction<'_>, ns: &str, run_id: &str) -> Result<()> {
        let rowid: Option<i64> = tx
            .query_row(
                "SELECT rowid FROM executions_visibility WHERE namespace = ?1 AND run_id = ?2",
                params![ns, run_id],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(rowid) = rowid {
            tx.execute(TEXT_DELETE, params![rowid])?;
            tx.execute("DELETE FROM executions_visibility WHERE rowid = ?1", params![rowid])?;
        }
        Ok(())
    }

    /// The root run recorded for a run (for runs saved before roots were kept in their state).
    pub fn visibility_root(&self, ns: &str, run_id: &str) -> Result<Option<(String, String)>> {
        Ok(self
            .conn
            .query_row(
                "SELECT root_workflow_id, root_run_id FROM executions_visibility WHERE namespace = ?1 AND run_id = ?2",
                params![ns, run_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?)
    }

    /// Up to `limit` runs after `after` (by namespace and run id) whose visibility record is
    /// missing (saved before the table existed) or behind (a crash between saving the run and
    /// its record), with their state (no history) or the error decoding it.
    #[allow(clippy::type_complexity)]
    pub fn runs_without_visibility(
        &self,
        after: Option<&RunKey>,
        limit: i64,
    ) -> Result<Vec<(RunKey, Result<ExecState>)>> {
        let (ans, arun) = after.cloned().unwrap_or_default();
        let mut st = self.conn.prepare(
            "SELECT e.namespace, e.run_id, e.state FROM executions e
             LEFT JOIN executions_visibility v ON v.namespace = e.namespace AND v.run_id = e.run_id
             WHERE (v.run_id IS NULL OR v.status != e.status) AND (e.namespace, e.run_id) > (?1, ?2)
             ORDER BY e.namespace, e.run_id LIMIT ?3",
        )?;
        let rows = st.query_map(params![ans, arun, limit], |r| {
            Ok(((r.get(0)?, r.get(1)?), r.get::<_, Vec<u8>>(2)?))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (key, blob) = row?;
            let state = <ExecState as prost::Message>::decode(blob.as_slice()).map_err(anyhow::Error::from);
            out.push((key, state));
        }
        Ok(out)
    }
}
