use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::Notify;
use tokio::time::{self, Instant};

// Owns the purge task: dropping it tells the task to stop.
pub struct DbDropGuard {
    db: Db,
}

#[derive(Clone)]
pub struct Db {
    shared: Arc<Shared>,
}

struct Shared {
    state: Mutex<State>,
    background_task: Notify,
}

#[derive(Default)]
struct State {
    entries: HashMap<String, Entry>,
    // (deadline, key), ordered so the next key to expire comes first
    expirations: BTreeSet<(Instant, String)>,
    shutdown: bool,
}

struct Entry {
    data: Bytes,
    expires_at: Option<Instant>,
}

impl Entry {
    fn is_expired(&self) -> bool {
        self.expires_at.is_some_and(|when| when <= Instant::now())
    }
}

impl State {
    // Expired entries are dropped on access, so callers never see them.
    fn get(&mut self, key: &str) -> Option<&Entry> {
        if self.entries.get(key)?.is_expired() {
            self.remove(key);
            return None;
        }
        self.entries.get(key)
    }

    fn remove(&mut self, key: &str) -> Option<Entry> {
        let entry = self.entries.remove(key)?;
        if let Some(when) = entry.expires_at {
            self.expirations.remove(&(when, key.to_string()));
        }
        Some(entry)
    }

    fn next_expiration(&self) -> Option<Instant> {
        self.expirations.first().map(|(when, _)| *when)
    }
}

impl DbDropGuard {
    #[allow(clippy::new_without_default)]
    pub fn new() -> DbDropGuard {
        DbDropGuard { db: Db::new() }
    }

    pub fn db(&self) -> Db {
        self.db.clone()
    }
}

impl Drop for DbDropGuard {
    fn drop(&mut self) {
        self.db.shutdown_purge_task();
    }
}

impl Db {
    // Spawns the purge task, so it has to run inside a Tokio runtime.
    #[allow(clippy::new_without_default)]
    pub fn new() -> Db {
        let shared = Arc::new(Shared {
            state: Mutex::new(State::default()),
            background_task: Notify::new(),
        });
        tokio::spawn(purge_expired_tasks(shared.clone()));

        Db { shared }
    }

    pub fn get(&self, key: &str) -> Option<Bytes> {
        let mut state = self.shared.state.lock().unwrap();
        state.get(key).map(|entry| entry.data.clone())
    }

    pub fn exists(&self, key: &str) -> bool {
        let mut state = self.shared.state.lock().unwrap();
        state.get(key).is_some()
    }

    pub fn set(&self, key: String, data: Bytes, expire: Option<Duration>) {
        // an overflowing deadline is so far away that it is the same as no deadline
        let expires_at = expire.and_then(|duration| Instant::now().checked_add(duration));

        let mut state = self.shared.state.lock().unwrap();

        // the purge task only needs a nudge when this key becomes the next to expire
        let notify =
            expires_at.is_some_and(|when| state.next_expiration().is_none_or(|next| when < next));

        // forget the deadline of the value being overwritten
        state.remove(&key);
        if let Some(when) = expires_at {
            state.expirations.insert((when, key.clone()));
        }
        state.entries.insert(key, Entry { data, expires_at });
        drop(state);

        if notify {
            self.shared.background_task.notify_one();
        }
    }

    pub fn del(&self, key: &str) -> bool {
        let mut state = self.shared.state.lock().unwrap();
        state.remove(key).is_some_and(|entry| !entry.is_expired())
    }

    fn shutdown_purge_task(&self) {
        self.shared.state.lock().unwrap().shutdown = true;
        self.shared.background_task.notify_one();
    }
}

impl Shared {
    fn is_shutdown(&self) -> bool {
        self.state.lock().unwrap().shutdown
    }

    // Removes everything past its deadline and returns the next deadline, if any.
    fn purge_expired_keys(&self) -> Option<Instant> {
        let mut state = self.state.lock().unwrap();
        let now = Instant::now();

        loop {
            let &(when, _) = state.expirations.first()?;
            if when > now {
                return Some(when);
            }
            if let Some((_, key)) = state.expirations.pop_first() {
                state.entries.remove(&key);
            }
        }
    }
}

async fn purge_expired_tasks(shared: Arc<Shared>) {
    while !shared.is_shutdown() {
        match shared.purge_expired_keys() {
            Some(when) => {
                tokio::select! {
                    _ = time::sleep_until(when) => {}
                    _ = shared.background_task.notified() => {}
                }
            }
            None => shared.background_task.notified().await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn set_get_overwrite() {
        let db = Db::new();
        assert_eq!(db.get("a"), None);

        db.set("a".into(), Bytes::from("1"), None);
        db.set("a".into(), Bytes::from("2"), None);
        assert_eq!(db.get("a"), Some(Bytes::from("2")));
    }

    #[tokio::test]
    async fn del_reports_whether_key_existed() {
        let db = Db::new();
        db.set("a".into(), Bytes::from("1"), None);

        assert!(db.del("a"));
        assert!(!db.del("a"));
        assert!(!db.exists("a"));
    }

    #[tokio::test]
    async fn expired_key_is_gone() {
        let db = Db::new();
        db.set("a".into(), Bytes::from("1"), Some(Duration::from_millis(1)));
        db.set("b".into(), Bytes::from("2"), Some(Duration::from_secs(60)));

        std::thread::sleep(Duration::from_millis(5));

        assert_eq!(db.get("a"), None);
        assert!(!db.exists("a"));
        assert!(!db.del("a"));
        assert_eq!(db.get("b"), Some(Bytes::from("2")));
    }

    #[tokio::test(start_paused = true)]
    async fn purge_task_removes_untouched_keys() {
        let db = Db::new();
        db.set("a".into(), Bytes::from("1"), Some(Duration::from_secs(10)));
        db.set("b".into(), Bytes::from("2"), None);

        time::sleep(Duration::from_secs(11)).await;

        let state = db.shared.state.lock().unwrap();
        assert!(!state.entries.contains_key("a"));
        assert!(state.expirations.is_empty());
        assert!(state.entries.contains_key("b"));
    }

    #[tokio::test(start_paused = true)]
    async fn overwrite_without_ttl_cancels_old_deadline() {
        let db = Db::new();
        db.set("a".into(), Bytes::from("1"), Some(Duration::from_secs(10)));
        db.set("a".into(), Bytes::from("2"), None);

        time::sleep(Duration::from_secs(11)).await;

        assert_eq!(db.get("a"), Some(Bytes::from("2")));
        assert!(db.shared.state.lock().unwrap().expirations.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn earlier_deadline_wakes_the_task() {
        let db = Db::new();
        db.set(
            "late".into(),
            Bytes::from("1"),
            Some(Duration::from_secs(100)),
        );
        db.set(
            "soon".into(),
            Bytes::from("2"),
            Some(Duration::from_secs(5)),
        );

        time::sleep(Duration::from_secs(6)).await;

        let state = db.shared.state.lock().unwrap();
        assert!(!state.entries.contains_key("soon"));
        assert!(state.entries.contains_key("late"));
    }
}
