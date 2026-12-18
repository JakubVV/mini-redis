use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeSet, HashMap};
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::Notify;
use tokio::time::{self, Instant};

// Owns the purge task: dropping it tells the task to stop.
pub struct DbDropGuard {
    db: Db,
}

const SHARDS: usize = 16;

#[derive(Clone)]
pub struct Db {
    // keys are spread over independent shards, so unrelated keys never share a lock
    shards: Arc<[Arc<Shared>]>,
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
    // Spawns a purge task per shard, so it has to run inside a Tokio runtime.
    #[allow(clippy::new_without_default)]
    pub fn new() -> Db {
        Db::with_shards(SHARDS)
    }

    fn with_shards(count: usize) -> Db {
        let shards = (0..count)
            .map(|_| {
                let shard = Arc::new(Shared {
                    state: Mutex::new(State::default()),
                    background_task: Notify::new(),
                });
                tokio::spawn(purge_expired_tasks(shard.clone()));
                shard
            })
            .collect();

        Db { shards }
    }

    fn shard(&self, key: &str) -> &Shared {
        let mut hasher = DefaultHasher::new();
        key.hash(&mut hasher);
        &self.shards[hasher.finish() as usize % self.shards.len()]
    }

    pub fn get(&self, key: &str) -> Option<Bytes> {
        let mut state = self.shard(key).state.lock().unwrap();
        state.get(key).map(|entry| entry.data.clone())
    }

    pub fn exists(&self, key: &str) -> bool {
        let mut state = self.shard(key).state.lock().unwrap();
        state.get(key).is_some()
    }

    pub fn set(&self, key: String, data: Bytes, expire: Option<Duration>) {
        // an overflowing deadline is so far away that it is the same as no deadline
        let expires_at = expire.and_then(|duration| Instant::now().checked_add(duration));

        let shard = self.shard(&key);
        let mut state = shard.state.lock().unwrap();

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
            shard.background_task.notify_one();
        }
    }

    pub fn del(&self, key: &str) -> bool {
        let mut state = self.shard(key).state.lock().unwrap();
        state.remove(key).is_some_and(|entry| !entry.is_expired())
    }

    fn shutdown_purge_task(&self) {
        for shard in self.shards.iter() {
            shard.state.lock().unwrap().shutdown = true;
            shard.background_task.notify_one();
        }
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
        let db = Db::with_shards(1);
        db.set("a".into(), Bytes::from("1"), Some(Duration::from_secs(10)));
        db.set("b".into(), Bytes::from("2"), None);

        time::sleep(Duration::from_secs(11)).await;

        let state = db.shard("a").state.lock().unwrap();
        assert!(!state.entries.contains_key("a"));
        assert!(state.expirations.is_empty());
        assert!(state.entries.contains_key("b"));
    }

    #[tokio::test(start_paused = true)]
    async fn overwrite_without_ttl_cancels_old_deadline() {
        let db = Db::with_shards(1);
        db.set("a".into(), Bytes::from("1"), Some(Duration::from_secs(10)));
        db.set("a".into(), Bytes::from("2"), None);

        time::sleep(Duration::from_secs(11)).await;

        assert_eq!(db.get("a"), Some(Bytes::from("2")));
        assert!(db.shard("a").state.lock().unwrap().expirations.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn earlier_deadline_wakes_the_task() {
        let db = Db::with_shards(1);
        // let the purge task start and go to sleep, otherwise it would simply
        // find both keys on its first look and never need to be woken up
        tokio::task::yield_now().await;

        db.set(
            "late".into(),
            Bytes::from("1"),
            Some(Duration::from_secs(100)),
        );
        tokio::task::yield_now().await;

        db.set(
            "soon".into(),
            Bytes::from("2"),
            Some(Duration::from_secs(5)),
        );

        time::sleep(Duration::from_secs(6)).await;

        let state = db.shard("a").state.lock().unwrap();
        assert!(!state.entries.contains_key("soon"));
        assert!(state.entries.contains_key("late"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_writers_do_not_lose_updates() {
        const TASKS: usize = 8;
        const KEYS: usize = 500;

        let db = Db::new();
        let mut tasks = Vec::new();
        for task in 0..TASKS {
            let db = db.clone();
            tasks.push(tokio::spawn(async move {
                for i in 0..KEYS {
                    let key = format!("k{task}-{i}");
                    let value = Bytes::from(i.to_string());
                    db.set(key.clone(), value.clone(), None);
                    assert_eq!(db.get(&key), Some(value));
                }
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }

        for task in 0..TASKS {
            for i in 0..KEYS {
                assert!(db.exists(&format!("k{task}-{i}")));
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_access_to_one_key_stays_consistent() {
        let db = Db::new();
        let mut tasks = Vec::new();
        for task in 0..8 {
            let db = db.clone();
            tasks.push(tokio::spawn(async move {
                for i in 0..500 {
                    let value = Bytes::from(format!("{task}-{i}"));
                    db.set("shared".into(), value, Some(Duration::from_secs(60)));
                    // another task may have overwritten or deleted it, but never half of it
                    if let Some(got) = db.get("shared") {
                        assert!(got.contains(&b'-'));
                    }
                    db.del("shared");
                }
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }

        let state = db.shard("shared").state.lock().unwrap();
        assert_eq!(state.entries.len(), state.expirations.len());
    }

    #[tokio::test]
    async fn keys_are_spread_over_all_shards() {
        let db = Db::new();
        for i in 0..1000 {
            db.set(format!("key{i}"), Bytes::from("v"), None);
        }

        let sizes: Vec<usize> = db
            .shards
            .iter()
            .map(|shard| shard.state.lock().unwrap().entries.len())
            .collect();
        assert_eq!(sizes.len(), SHARDS);
        assert_eq!(sizes.iter().sum::<usize>(), 1000);
        assert!(sizes.iter().all(|&n| n > 0), "empty shard in {sizes:?}");
    }

    #[tokio::test]
    async fn same_key_always_lands_in_the_same_shard() {
        let db = Db::new();
        let first = db.shard("some-key") as *const Shared;
        for _ in 0..10 {
            assert_eq!(db.shard("some-key") as *const Shared, first);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_the_guard_stops_every_purge_task() {
        let guard = DbDropGuard::new();
        let db = guard.db();
        // each shard is held by the Db and by its own purge task
        assert!(db.shards.iter().all(|shard| Arc::strong_count(shard) == 2));

        drop(guard);
        time::sleep(Duration::from_millis(10)).await;

        assert!(db.shards.iter().all(|shard| Arc::strong_count(shard) == 1));
    }

    #[tokio::test(start_paused = true)]
    async fn expired_keys_are_purged_in_every_shard() {
        let db = Db::new();
        for i in 0..200 {
            db.set(
                format!("key{i}"),
                Bytes::from("v"),
                Some(Duration::from_secs(5)),
            );
        }

        time::sleep(Duration::from_secs(6)).await;

        for shard in db.shards.iter() {
            let state = shard.state.lock().unwrap();
            assert!(state.entries.is_empty());
            assert!(state.expirations.is_empty());
        }
    }
}
