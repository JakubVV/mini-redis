use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::Notify;
use tokio::time::Instant;

#[derive(Clone, Default)]
pub struct Db {
    shared: Arc<Shared>,
}

#[derive(Default)]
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

impl Db {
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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn set_get_overwrite() {
        let db = Db::default();
        assert_eq!(db.get("a"), None);

        db.set("a".into(), Bytes::from("1"), None);
        db.set("a".into(), Bytes::from("2"), None);
        assert_eq!(db.get("a"), Some(Bytes::from("2")));
    }

    #[test]
    fn del_reports_whether_key_existed() {
        let db = Db::default();
        db.set("a".into(), Bytes::from("1"), None);

        assert!(db.del("a"));
        assert!(!db.del("a"));
        assert!(!db.exists("a"));
    }

    #[test]
    fn expired_key_is_gone() {
        let db = Db::default();
        db.set("a".into(), Bytes::from("1"), Some(Duration::from_millis(1)));
        db.set("b".into(), Bytes::from("2"), Some(Duration::from_secs(60)));

        std::thread::sleep(Duration::from_millis(5));

        assert_eq!(db.get("a"), None);
        assert!(!db.exists("a"));
        assert!(!db.del("a"));
        assert_eq!(db.get("b"), Some(Bytes::from("2")));
    }
}
