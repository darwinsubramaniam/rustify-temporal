//! Worker deployments (see `engine::deployments`): each deployment's state, each version's
//! state and the deployment data each task queue has seen. The rows one change touches are
//! queued and written with the engine's next save, in the same transaction.

use anyhow::Result;
use rusqlite::{Connection, OptionalExtension, Transaction, params};

use super::Store;

pub fn create(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS worker_deployments (
            namespace  TEXT NOT NULL,
            name       TEXT NOT NULL,
            touched_ms INTEGER NOT NULL,
            state      BLOB NOT NULL,
            PRIMARY KEY (namespace, name)
         );
         CREATE TABLE IF NOT EXISTS worker_deployment_versions (
            namespace  TEXT NOT NULL,
            deployment TEXT NOT NULL,
            build_id   TEXT NOT NULL,
            state      BLOB NOT NULL,
            PRIMARY KEY (namespace, deployment, build_id)
         );
         CREATE TABLE IF NOT EXISTS worker_deployment_task_queues (
            namespace  TEXT NOT NULL,
            task_queue TEXT NOT NULL,
            task_type  INTEGER NOT NULL,
            data       BLOB NOT NULL,
            PRIMARY KEY (namespace, task_queue, task_type)
         );",
    )?;
    Ok(())
}

/// One row to write (`None` data: remove the row).
#[derive(Clone, Debug)]
pub enum Write {
    Deployment {
        ns: String,
        name: String,
        touched_ms: i64,
        data: Option<Vec<u8>>,
    },
    Version {
        ns: String,
        deployment: String,
        build_id: String,
        data: Option<Vec<u8>>,
    },
    TaskQueue {
        ns: String,
        tq: String,
        task_type: i32,
        data: Option<Vec<u8>>,
    },
}

pub fn write(tx: &Transaction<'_>, rows: &[Write]) -> Result<()> {
    for w in rows {
        match w {
            Write::Deployment {
                ns,
                name,
                touched_ms,
                data: Some(d),
            } => tx.execute(
                "INSERT INTO worker_deployments (namespace, name, touched_ms, state) VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT (namespace, name) DO UPDATE SET touched_ms = excluded.touched_ms, state = excluded.state",
                params![ns, name, touched_ms, d],
            )?,
            Write::Deployment { ns, name, data: None, .. } => tx.execute(
                "DELETE FROM worker_deployments WHERE namespace = ?1 AND name = ?2",
                params![ns, name],
            )?,
            Write::Version {
                ns,
                deployment,
                build_id,
                data: Some(d),
            } => tx.execute(
                "INSERT INTO worker_deployment_versions (namespace, deployment, build_id, state) VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT (namespace, deployment, build_id) DO UPDATE SET state = excluded.state",
                params![ns, deployment, build_id, d],
            )?,
            Write::Version {
                ns,
                deployment,
                build_id,
                data: None,
            } => tx.execute(
                "DELETE FROM worker_deployment_versions WHERE namespace = ?1 AND deployment = ?2 AND build_id = ?3",
                params![ns, deployment, build_id],
            )?,
            Write::TaskQueue {
                ns,
                tq,
                task_type,
                data: Some(d),
            } => tx.execute(
                "INSERT INTO worker_deployment_task_queues (namespace, task_queue, task_type, data) VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT (namespace, task_queue, task_type) DO UPDATE SET data = excluded.data",
                params![ns, tq, task_type, d],
            )?,
            Write::TaskQueue {
                ns,
                tq,
                task_type,
                data: None,
            } => tx.execute(
                "DELETE FROM worker_deployment_task_queues WHERE namespace = ?1 AND task_queue = ?2 AND task_type = ?3",
                params![ns, tq, task_type],
            )?,
        };
    }
    Ok(())
}

/// A saved deployment: (namespace, name, last change in ms, encoded state).
pub type DeploymentRow = (String, String, i64, Vec<u8>);
/// A saved version: (namespace, deployment, build id, encoded state).
pub type VersionRow = (String, String, String, Vec<u8>);
/// A task queue's deployment data: (namespace, task queue, type, encoded data).
pub type DeploymentTqRow = (String, String, i32, Vec<u8>);

impl Store {
    /// Queue rows for the next save.
    pub fn queue_deployment_rows(&mut self, rows: impl IntoIterator<Item = Write>) {
        self.pending_deployments.extend(rows);
    }

    /// Take the rows a failed save left queued (to put the state back as saved).
    pub fn take_pending_deployment_rows(&mut self) -> Vec<Write> {
        std::mem::take(&mut self.pending_deployments)
    }

    pub fn load_deployments(&self) -> Result<Vec<DeploymentRow>> {
        let mut st = self
            .conn
            .prepare("SELECT namespace, name, touched_ms, state FROM worker_deployments")?;
        let rows = st.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    pub fn load_deployment_versions(&self) -> Result<Vec<VersionRow>> {
        let mut st = self
            .conn
            .prepare("SELECT namespace, deployment, build_id, state FROM worker_deployment_versions")?;
        let rows = st.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    pub fn load_deployment_tqs(&self) -> Result<Vec<DeploymentTqRow>> {
        let mut st = self
            .conn
            .prepare("SELECT namespace, task_queue, task_type, data FROM worker_deployment_task_queues")?;
        let rows = st.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    /// One deployment row: (last change in ms, encoded state).
    pub fn load_deployment(&self, ns: &str, name: &str) -> Result<Option<(i64, Vec<u8>)>> {
        Ok(self
            .conn
            .query_row(
                "SELECT touched_ms, state FROM worker_deployments WHERE namespace = ?1 AND name = ?2",
                params![ns, name],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?)
    }

    pub fn load_deployment_version(&self, ns: &str, deployment: &str, build_id: &str) -> Result<Option<Vec<u8>>> {
        Ok(self
            .conn
            .query_row(
                "SELECT state FROM worker_deployment_versions WHERE namespace = ?1 AND deployment = ?2 AND build_id = ?3",
                params![ns, deployment, build_id],
                |r| r.get(0),
            )
            .optional()?)
    }

    pub fn load_deployment_tq(&self, ns: &str, tq: &str, task_type: i32) -> Result<Option<Vec<u8>>> {
        Ok(self
            .conn
            .query_row(
                "SELECT data FROM worker_deployment_task_queues WHERE namespace = ?1 AND task_queue = ?2 AND task_type = ?3",
                params![ns, tq, task_type],
                |r| r.get(0),
            )
            .optional()?)
    }
}
