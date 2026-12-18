use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use bytes::Bytes;

pub type Db = Arc<Mutex<HashMap<String, Bytes>>>;
