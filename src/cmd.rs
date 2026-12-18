use bytes::Bytes;

use crate::db::Db;
use crate::frame::Frame;

#[derive(Debug, PartialEq)]
pub enum Command {
    Ping(Option<Bytes>),
    Echo(Bytes),
    Get(String),
    Set(String, Bytes),
    Del(Vec<String>),
    Exists(Vec<String>),
}

impl Command {
    // On failure the error text is meant to be sent back to the client as is.
    pub fn from_frame(frame: Frame) -> Result<Command, String> {
        let mut args = into_args(frame)?;
        if args.is_empty() {
            return Err("ERR empty command".into());
        }
        let name = String::from_utf8_lossy(&args.remove(0)).to_ascii_uppercase();

        match name.as_str() {
            "PING" => match args.as_slice() {
                [] => Ok(Command::Ping(None)),
                [msg] => Ok(Command::Ping(Some(msg.clone()))),
                _ => Err(wrong_args("ping")),
            },
            "ECHO" => match args.as_slice() {
                [msg] => Ok(Command::Echo(msg.clone())),
                _ => Err(wrong_args("echo")),
            },
            "GET" => match args.as_slice() {
                [key] => Ok(Command::Get(to_key(key)?)),
                _ => Err(wrong_args("get")),
            },
            "SET" => match args.as_slice() {
                [key, value] => Ok(Command::Set(to_key(key)?, value.clone())),
                _ => Err(wrong_args("set")),
            },
            "DEL" if !args.is_empty() => Ok(Command::Del(to_keys(&args)?)),
            "DEL" => Err(wrong_args("del")),
            "EXISTS" if !args.is_empty() => Ok(Command::Exists(to_keys(&args)?)),
            "EXISTS" => Err(wrong_args("exists")),
            _ => Err(format!("ERR unknown command '{}'", name.to_lowercase())),
        }
    }

    pub fn apply(self, db: &Db) -> Frame {
        match self {
            Command::Ping(None) => Frame::Simple("PONG".into()),
            Command::Ping(Some(msg)) | Command::Echo(msg) => Frame::Bulk(msg),
            Command::Get(key) => match db.lock().unwrap().get(&key) {
                Some(value) => Frame::Bulk(value.clone()),
                None => Frame::Null,
            },
            Command::Set(key, value) => {
                db.lock().unwrap().insert(key, value);
                Frame::Simple("OK".into())
            }
            Command::Del(keys) => {
                let mut db = db.lock().unwrap();
                let removed = keys.iter().filter(|key| db.remove(*key).is_some()).count();
                Frame::Integer(removed as i64)
            }
            Command::Exists(keys) => {
                let db = db.lock().unwrap();
                let found = keys.iter().filter(|key| db.contains_key(*key)).count();
                Frame::Integer(found as i64)
            }
        }
    }
}

fn into_args(frame: Frame) -> Result<Vec<Bytes>, String> {
    let Frame::Array(items) = frame else {
        return Err("ERR Protocol error: expected array".into());
    };

    items
        .into_iter()
        .map(|item| match item {
            Frame::Bulk(data) => Ok(data),
            _ => Err("ERR Protocol error: expected bulk string".into()),
        })
        .collect()
}

fn to_key(data: &Bytes) -> Result<String, String> {
    String::from_utf8(data.to_vec()).map_err(|_| "ERR key is not valid utf-8".into())
}

fn to_keys(data: &[Bytes]) -> Result<Vec<String>, String> {
    data.iter().map(to_key).collect()
}

fn wrong_args(name: &str) -> String {
    format!("ERR wrong number of arguments for '{name}' command")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(args: &[&str]) -> Frame {
        Frame::Array(
            args.iter()
                .map(|arg| Frame::Bulk(Bytes::copy_from_slice(arg.as_bytes())))
                .collect(),
        )
    }

    #[test]
    fn parses_commands_case_insensitively() {
        let cmd = Command::from_frame(request(&["sEt", "a", "1"])).unwrap();
        assert_eq!(cmd, Command::Set("a".into(), Bytes::from("1")));
    }

    #[test]
    fn rejects_bad_input() {
        let err = Command::from_frame(request(&["FOO"])).unwrap_err();
        assert_eq!(err, "ERR unknown command 'foo'");

        let err = Command::from_frame(request(&["GET"])).unwrap_err();
        assert_eq!(err, "ERR wrong number of arguments for 'get' command");

        assert!(Command::from_frame(request(&[])).is_err());
        assert!(Command::from_frame(Frame::Integer(1)).is_err());
    }

    #[test]
    fn set_get_del() {
        let db = Db::default();
        let set = Command::from_frame(request(&["SET", "a", "1"])).unwrap();
        assert_eq!(set.apply(&db), Frame::Simple("OK".into()));

        let get = Command::from_frame(request(&["GET", "a"])).unwrap();
        assert_eq!(get.apply(&db), Frame::Bulk(Bytes::from("1")));

        let exists = Command::from_frame(request(&["EXISTS", "a", "b"])).unwrap();
        assert_eq!(exists.apply(&db), Frame::Integer(1));

        let del = Command::from_frame(request(&["DEL", "a", "b"])).unwrap();
        assert_eq!(del.apply(&db), Frame::Integer(1));

        let get = Command::from_frame(request(&["GET", "a"])).unwrap();
        assert_eq!(get.apply(&db), Frame::Null);
    }
}
