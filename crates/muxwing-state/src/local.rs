//! Process-local permits and caller-scoped video jobs. No database is opened
//! until the first video operation. SQLite work never blocks a proxy worker.
use crate::{Unavailable, now_ms, videos::Job};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

type Result<T> = std::result::Result<T, Unavailable>;

pub(crate) struct Local {
    capacity: Mutex<HashMap<String, usize>>,
    db: Arc<Mutex<Option<Connection>>>,
    path: PathBuf,
}

fn expires(ttl: Duration) -> i64 {
    let timestamp = u128::from(now_ms()) + ttl.as_millis();
    i64::try_from(timestamp).unwrap_or(i64::MAX)
}

impl Local {
    pub fn new(path: PathBuf) -> Self {
        Self {
            capacity: Mutex::default(),
            db: Arc::default(),
            path,
        }
    }

    pub fn acquire(&self, key: &str, limit: usize) -> Result<bool> {
        let mut counts = self.capacity.lock().map_err(|_| Unavailable)?;
        let count = counts.entry(key.to_owned()).or_default();
        if *count >= limit {
            return Ok(false);
        }
        *count += 1;
        Ok(true)
    }

    pub fn release(&self, key: &str) {
        let mut counts = self.capacity.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(count) = counts.get_mut(key) {
            *count -= 1;
            if *count == 0 {
                counts.remove(key);
            }
        }
    }

    pub async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T> + Send + 'static,
    ) -> Result<T> {
        let db = self.db.clone();
        let path = self.path.clone();
        tokio::task::spawn_blocking(move || {
            let mut guard = db.lock().map_err(|_| Unavailable)?;
            if guard.is_none() {
                *guard = Some(open(path)?);
            }
            let connection = guard.as_mut().ok_or(Unavailable)?;
            let tx = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|_| Unavailable)?;
            tx.execute(
                "DELETE FROM records WHERE expires <= ?1",
                [i64::try_from(now_ms()).map_err(|_| Unavailable)?],
            )
            .map_err(|_| Unavailable)?;
            let value = f(&tx).map_err(|_| Unavailable)?;
            tx.commit().map_err(|_| Unavailable)?;
            Ok(value)
        })
        .await
        .map_err(|_| Unavailable)?
    }

    pub async fn insert(
        &self,
        key: String,
        scope: String,
        id: String,
        value: String,
        input: Option<String>,
        expires: u64,
    ) -> Result<()> {
        let expires = i64::try_from(expires).map_err(|_| Unavailable)?;
        self.run(move |tx| {
            tx.execute(
                "INSERT INTO records(key,scope,id,value,input,expires) VALUES(?,?,?,?,?,?)",
                params![key, scope, id, value, input, expires],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn get(&self, key: &str) -> Result<Option<String>> {
        let key = key.to_owned();
        self.run(move |tx| {
            tx.query_row("SELECT value FROM records WHERE key=?", [key], |r| r.get(0))
                .optional()
        })
        .await
    }

    pub async fn list(
        &self,
        scope: String,
        after: Option<String>,
        limit: usize,
        ascending: bool,
    ) -> Result<(Vec<Job>, bool)> {
        let fetch_count = i64::try_from(limit.saturating_add(1)).map_err(|_| Unavailable)?;
        let mut values = self
            .run(move |tx| {
                let cursor = match after {
                    Some(id) => tx.query_row(
                        "SELECT seq FROM records WHERE scope=? AND id=?",
                        params![scope, id],
                        |r| r.get::<_, i64>(0),
                    )?,
                    None => {
                        if ascending {
                            0
                        } else {
                            i64::MAX
                        }
                    }
                };
                let sql = if ascending {
                    "SELECT value FROM records WHERE scope=? AND seq>? ORDER BY seq LIMIT ?"
                } else {
                    "SELECT value FROM records WHERE scope=? AND seq<? ORDER BY seq DESC LIMIT ?"
                };
                let mut statement = tx.prepare(sql)?;
                statement
                    .query_map(params![scope, cursor, fetch_count], |r| {
                        r.get::<_, String>(0)
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .await?;
        let more = values.len() > limit;
        values.truncate(limit);
        let jobs = values
            .iter()
            .map(|v| serde_json::from_str(v).map_err(|_| Unavailable))
            .collect::<Result<_>>()?;
        Ok((jobs, more))
    }

    pub async fn remove(&self, key: String) -> Result<()> {
        self.run(move |tx| {
            tx.execute("DELETE FROM records WHERE key=?", [key])
                .map(|_| ())
        })
        .await
    }

    pub async fn acquire_lease(&self, key: &str, owner: &str, ttl: Duration) -> Result<bool> {
        let (key, owner) = (key.to_owned(), owner.to_owned());
        self.run(move |tx| {
            Ok(tx.execute(
                "INSERT OR IGNORE INTO records(key,value,expires) VALUES(?,?,?)",
                params![key, owner, expires(ttl)],
            )? == 1)
        })
        .await
    }

    pub async fn delete_if(&self, key: &str, owner: &str) -> Result<()> {
        let (key, owner) = (key.to_owned(), owner.to_owned());
        self.run(move |tx| release(tx, &key, &owner).map(|_| ()))
            .await
    }

    pub async fn delete_owned(&self, key: &str, owner: &str, record: &str) -> Result<bool> {
        let (key, owner, record) = (key.to_owned(), owner.to_owned(), record.to_owned());
        self.run(move |tx| {
            if !release(tx, &key, &owner)? {
                return Ok(false);
            }
            Ok(tx.execute("DELETE FROM records WHERE key=?", [record])? == 1)
        })
        .await
    }

    // Consume input and persist the submitting checkpoint in one commit.
    // A crash between this return and the POST can lose work, never repeat it.
    pub async fn claim(
        &self,
        key: &str,
        owner: &str,
        record: &str,
        value: &str,
        ttl: Duration,
    ) -> Result<Option<String>> {
        let (key, owner, record, value) = (
            key.to_owned(),
            owner.to_owned(),
            record.to_owned(),
            value.to_owned(),
        );
        self.run(move|tx|{
            let input=tx.query_row("SELECT input FROM records WHERE key=? AND input IS NOT NULL AND EXISTS(SELECT 1 FROM records WHERE key=? AND value=?)",
                params![record,key,owner],|r|r.get::<_,String>(0)).optional()?;
            if input.is_some(){
                tx.execute("UPDATE records SET value=?,input=NULL,expires=? WHERE key=?",params![value,expires(ttl),record])?;
            }
            Ok(input)
        }).await
    }

    pub async fn publish(
        &self,
        key: &str,
        owner: &str,
        record: &str,
        value: &str,
        drop_input: bool,
        ttl: Duration,
    ) -> Result<bool> {
        let (key, owner, record, value) = (
            key.to_owned(),
            owner.to_owned(),
            record.to_owned(),
            value.to_owned(),
        );
        self.run(move|tx|{
            if !release(tx,&key,&owner)? {return Ok(false);}
            Ok(tx.execute("UPDATE records SET value=?,expires=?,input=CASE WHEN ? THEN NULL ELSE input END WHERE key=?",params![value,expires(ttl),drop_input,record])?==1)
        }).await
    }
}

fn release(tx: &Transaction<'_>, key: &str, owner: &str) -> rusqlite::Result<bool> {
    Ok(tx.execute(
        "DELETE FROM records WHERE key=? AND value=?",
        params![key, owner],
    )? == 1)
}

fn open(path: PathBuf) -> Result<Connection> {
    use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::DirBuilder::new()
            .mode(0o700)
            .recursive(true)
            .create(parent)
            .map_err(|_| Unavailable)?;
    }
    // macOS temporary directories can have symlinked ancestors. Resolve
    // those first, retaining NOFOLLOW for the database file itself.
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(std::path::Path::new("."));
    let path = parent
        .canonicalize()
        .map_err(|_| Unavailable)?
        .join(path.file_name().ok_or(Unavailable)?);
    let mut options = std::fs::OpenOptions::new();
    options.create_new(true).write(true).mode(0o600);
    match options.open(&path) {
        Ok(_) => (),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => (),
        _ => return Err(Unavailable),
    }
    use rusqlite::OpenFlags;
    let db = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
    .map_err(|_| Unavailable)?;
    db.busy_timeout(Duration::from_secs(1))
        .map_err(|_| Unavailable)?;
    db.execute_batch(
        "PRAGMA synchronous=FULL;
        PRAGMA secure_delete=ON;
        CREATE TABLE IF NOT EXISTS records(
            seq INTEGER PRIMARY KEY AUTOINCREMENT, key TEXT UNIQUE NOT NULL,
            scope TEXT,id TEXT,value TEXT NOT NULL,input TEXT,expires INTEGER NOT NULL,
            UNIQUE(scope,id));
        CREATE INDEX IF NOT EXISTS by_scope ON records(scope,seq);
        CREATE INDEX IF NOT EXISTS by_expiry ON records(expires);",
    )
    .map_err(|_| Unavailable)?;
    Ok(db)
}
