//! Worker deployments (see `engine::deployments`): each deployment's state, each version's
//! state and the deployment data each task queue has seen, saved as they change.

use anyhow::Result;
use rusqlite::{Connection, params};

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

/// A saved deployment: (namespace, name, last change in ms, encoded state).
pub type DeploymentRow = (String, String, i64, Vec<u8>);
/// A saved version: (namespace, deployment, build id, encoded state).
pub type VersionRow = (String, String, String, Vec<u8>);
/// A task queue's deployment data: (namespace, task queue, type, encoded data).
pub type DeploymentTqRow = (String, String, i32, Vec<u8>);

impl Store {
    /// Save a deployment (None: remove it).
    pub fn save_deployment(&self, ns: &str, name: &str, touched_ms: i64, state: Option<&[u8]>) -> Result<()> {
        match state {
            Some(s) => self.conn.execute(
                "INSERT INTO worker_deployments (namespace, name, touched_ms, state) VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT (namespace, name) DO UPDATE SET touched_ms = excluded.touched_ms, state = excluded.state",
                params![ns, name, touched_ms, s],
            )?,
            None => self.conn.execute(
                "DELETE FROM worker_deployments WHERE namespace = ?1 AND name = ?2",
                params![ns, name],
            )?,
        };
        Ok(())
    }

    /// Save a deployment version (None: remove it).
    pub fn save_deployment_version(
        &self,
        ns: &str,
        deployment: &str,
        build_id: &str,
        state: Option<&[u8]>,
    ) -> Result<()> {
        match state {
            Some(s) => self.conn.execute(
                "INSERT INTO worker_deployment_versions (namespace, deployment, build_id, state) VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT (namespace, deployment, build_id) DO UPDATE SET state = excluded.state",
                params![ns, deployment, build_id, s],
            )?,
            None => self.conn.execute(
                "DELETE FROM worker_deployment_versions WHERE namespace = ?1 AND deployment = ?2 AND build_id = ?3",
                params![ns, deployment, build_id],
            )?,
        };
        Ok(())
    }

    /// Save a task queue's deployment data (None: remove it).
    pub fn save_deployment_tq(&self, ns: &str, tq: &str, task_type: i32, data: Option<&[u8]>) -> Result<()> {
        match data {
            Some(d) => self.conn.execute(
                "INSERT INTO worker_deployment_task_queues (namespace, task_queue, task_type, data) VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT (namespace, task_queue, task_type) DO UPDATE SET data = excluded.data",
                params![ns, tq, task_type, d],
            )?,
            None => self.conn.execute(
                "DELETE FROM worker_deployment_task_queues WHERE namespace = ?1 AND task_queue = ?2 AND task_type = ?3",
                params![ns, tq, task_type],
            )?,
        };
        Ok(())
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
}
