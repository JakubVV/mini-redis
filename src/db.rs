use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use tokio::time::Instant;

#[derive(Clone, Default)]
pub struct Db {
    shared: Arc<Shared>,
}

#[derive(Default)]
struct Shared {
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    entries: HashMap<String, Entry>,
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
            self.entries.remove(key);
            return None;
        }
        self.entries.get(key)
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
        state.entries.insert(key, Entry { data, expires_at });
    }

    pub fn del(&self, key: &str) -> bool {
        let mut state = self.shared.state.lock().unwrap();
        state
            .entries
            .remove(key)
            .is_some_and(|entry| !entry.is_expired())
    }
}
