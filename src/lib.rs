use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use std::{
    fs::{File, OpenOptions},
    path::Path,
    sync::{Arc, Mutex},
};

pub type QueueError = Box<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, QueueError>;

#[derive(Clone, Copy, Deserialize)]
pub struct Work {
    pub value: i32,
    pub delay_ms: u32,
}

#[derive(Debug, Serialize)]
pub struct Job {
    pub id: i64,
    pub status: String,
    pub attempts: i64,
    pub result: Option<i64>,
}

struct Database {
    connection: Mutex<Connection>,
    _owner: File,
}

#[derive(Clone)]
pub struct Queue {
    database: Arc<Database>,
    capacity: u32,
}

impl Queue {
    pub fn open(path: &Path, capacity: u32) -> Result<Self> {
        let name = path.file_name().ok_or("database needs a file name")?;
        let path = if path.exists() {
            path.canonicalize()?
        } else {
            path.parent()
                .filter(|parent| !parent.as_os_str().is_empty())
                .unwrap_or(Path::new("."))
                .canonicalize()?
                .join(name)
        };
        let mut ownership_path = path.as_os_str().to_owned();
        ownership_path.push(".owner");
        let owner = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(ownership_path)?;
        fs2::FileExt::try_lock_exclusive(&owner)?;
        let connection = Connection::open(path)?;
        connection.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = FULL;
             CREATE TABLE IF NOT EXISTS jobs (
                 id INTEGER PRIMARY KEY,
                 value INTEGER NOT NULL,
                 delay_ms INTEGER NOT NULL,
                 status TEXT NOT NULL CHECK(status IN ('queued', 'running', 'done')),
                 attempts INTEGER NOT NULL DEFAULT 0,
                 result INTEGER
             );
             CREATE INDEX IF NOT EXISTS jobs_by_status_id ON jobs(status, id);
             UPDATE jobs SET status = 'queued' WHERE status = 'running';",
        )?;
        Ok(Self {
            database: Arc::new(Database {
                connection: Mutex::new(connection),
                _owner: owner,
            }),
            capacity,
        })
    }

    async fn sql<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&Connection) -> rusqlite::Result<T> + Send + 'static,
    ) -> Result<T> {
        let database = Arc::clone(&self.database);
        tokio::task::spawn_blocking(move || {
            let connection = database
                .connection
                .lock()
                .map_err(|_| "database lock poisoned")?;
            Ok(operation(&connection)?)
        })
        .await?
    }

    pub async fn submit(&self, work: Work) -> Result<Option<i64>> {
        let capacity = self.capacity;
        self.sql(move |db| {
            db.query_row(
                "INSERT INTO jobs(value, delay_ms, status)
             SELECT ?1, ?2, 'queued'
             WHERE (SELECT count(*) FROM jobs WHERE status IN ('queued','running')) < ?3
             RETURNING id",
                params![work.value, work.delay_ms, capacity],
                |row| row.get(0),
            )
            .optional()
        })
        .await
    }

    pub async fn get(&self, id: i64) -> Result<Option<Job>> {
        self.sql(move |db| {
            db.query_row(
                "SELECT id, status, attempts, result FROM jobs WHERE id=?1",
                [id],
                |row| {
                    Ok(Job {
                        id: row.get(0)?,
                        status: row.get(1)?,
                        attempts: row.get(2)?,
                        result: row.get(3)?,
                    })
                },
            )
            .optional()
        })
        .await
    }

    pub async fn claim(&self) -> Result<Option<(i64, Work)>> {
        self.sql(|db| {
            db.query_row(
                "UPDATE jobs SET status='running', attempts=attempts+1
             WHERE id=(SELECT id FROM jobs WHERE status='queued' ORDER BY id LIMIT 1)
             RETURNING id, value, delay_ms",
                [],
                |row| {
                    Ok((
                        row.get(0)?,
                        Work {
                            value: row.get(1)?,
                            delay_ms: row.get(2)?,
                        },
                    ))
                },
            )
            .optional()
        })
        .await
    }

    pub async fn complete(&self, id: i64, value: i64) -> Result<()> {
        let changed = self
            .sql(move |db| {
                db.execute(
                    "UPDATE jobs SET status='done', result=?2 WHERE id=?1 AND status='running'",
                    params![id, value],
                )
            })
            .await?;
        if changed != 1 {
            return Err(format!("job {id} is missing or inactive").into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const WORK: Work = Work {
        value: 3,
        delay_ms: 0,
    };

    #[tokio::test]
    async fn capacity_and_concurrent_claims() {
        let directory = tempfile::tempdir().unwrap();
        let queue = Queue::open(&directory.path().join("queue.db"), 2).unwrap();
        let first = queue.submit(WORK).await.unwrap().unwrap();
        let second = queue.submit(WORK).await.unwrap().unwrap();
        assert!(queue.submit(WORK).await.unwrap().is_none());
        let (a, b) = tokio::join!(queue.claim(), queue.claim());
        let mut claimed = [a.unwrap().unwrap().0, b.unwrap().unwrap().0];
        claimed.sort_unstable();
        assert_eq!(claimed, [first, second]);
        assert!(queue.submit(WORK).await.unwrap().is_none());
        queue.complete(first, 9).await.unwrap();
        assert!(queue.submit(WORK).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn restart_reclaims_interrupted_work_and_keeps_done_results() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("queue.db");
        let queue = Queue::open(&path, 2).unwrap();
        assert!(Queue::open(&path, 2).is_err());
        let finished = queue.submit(WORK).await.unwrap().unwrap();
        let interrupted = queue.submit(WORK).await.unwrap().unwrap();
        assert_eq!(queue.claim().await.unwrap().unwrap().0, finished);
        queue.complete(finished, 9).await.unwrap();
        assert_eq!(queue.claim().await.unwrap().unwrap().0, interrupted);
        drop(queue);
        let queue = Queue::open(&path, 2).unwrap();
        assert_eq!(queue.claim().await.unwrap().unwrap().0, interrupted);
        assert_eq!(queue.get(interrupted).await.unwrap().unwrap().attempts, 2);
        assert_eq!(queue.get(finished).await.unwrap().unwrap().result, Some(9));
    }
}
