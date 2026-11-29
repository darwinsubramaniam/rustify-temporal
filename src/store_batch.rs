//! The last progress a batch job's activity heartbeated, kept after the job's run closes: the
//! Go server still reports it for a stopped or canceled job (its closed run keeps the pending
//! activity), while this server's runs drop their activities when they close.

use anyhow::Result;
use rusqlite::{Connection, OptionalExtension, params};

use super::Store;

pub fn create(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS batch_progress (
            namespace TEXT NOT NULL,
            run_id    TEXT NOT NULL,
            details   BLOB NOT NULL,
            PRIMARY KEY (namespace, run_id)
         );",
    )?;
    Ok(())
}

impl Store {
    pub fn save_batch_progress(&self, ns: &str, run_id: &str, details: &[u8]) -> Result<()> {
        self.conn.execute(
            "INSERT INTO batch_progress (namespace, run_id, details) VALUES (?1, ?2, ?3)
             ON CONFLICT (namespace, run_id) DO UPDATE SET details = excluded.details",
            params![ns, run_id, details],
        )?;
        Ok(())
    }

    pub fn batch_progress(&self, ns: &str, run_id: &str) -> Result<Option<Vec<u8>>> {
        Ok(self
            .conn
            .query_row(
                "SELECT details FROM batch_progress WHERE namespace = ?1 AND run_id = ?2",
                params![ns, run_id],
                |r| r.get(0),
            )
            .optional()?)
    }
}
