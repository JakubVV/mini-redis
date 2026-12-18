use bytes::Bytes;
use std::time::Duration;

use crate::db::Db;
use crate::frame::Frame;

#[derive(Debug, PartialEq)]
pub enum Command {
    Ping(Option<Bytes>),
    Echo(Bytes),
    Get(String),
    Set(String, Bytes, Option<Duration>),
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
                [key, value, options @ ..] => Ok(Command::Set(
                    to_key(key)?,
                    value.clone(),
                    parse_expire(options)?,
                )),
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
            Command::Get(key) => db.get(&key).map_or(Frame::Null, Frame::Bulk),
            Command::Set(key, value, expire) => {
                db.set(key, value, expire);
                Frame::Simple("OK".into())
            }
            Command::Del(keys) => {
                let removed = keys.iter().filter(|key| db.del(key)).count();
                Frame::Integer(removed as i64)
            }
            Command::Exists(keys) => {
                let found = keys.iter().filter(|key| db.exists(key)).count();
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

fn parse_expire(options: &[Bytes]) -> Result<Option<Duration>, String> {
    let [unit, amount] = options else {
        return match options {
            [] => Ok(None),
            _ => Err("ERR syntax error".into()),
        };
    };

    let unit = String::from_utf8_lossy(unit).to_ascii_uppercase();
    let to_duration: fn(u64) -> Duration = match unit.as_str() {
        "EX" => Duration::from_secs,
        "PX" => Duration::from_millis,
        _ => return Err("ERR syntax error".into()),
    };

    let amount = std::str::from_utf8(amount)
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|&n| n > 0)
        .ok_or("ERR invalid expire time in 'set' command")?;

    Ok(Some(to_duration(amount)))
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
        assert_eq!(cmd, Command::Set("a".into(), Bytes::from("1"), None));
    }

    #[test]
    fn parses_expire_options() {
        let cmd = Command::from_frame(request(&["SET", "a", "1", "ex", "10"])).unwrap();
        let expected = Command::Set("a".into(), Bytes::from("1"), Some(Duration::from_secs(10)));
        assert_eq!(cmd, expected);

        let cmd = Command::from_frame(request(&["SET", "a", "1", "PX", "250"])).unwrap();
        let expected = Command::Set(
            "a".into(),
            Bytes::from("1"),
            Some(Duration::from_millis(250)),
        );
        assert_eq!(cmd, expected);

        for bad in [
            &["SET", "a", "1", "EX"][..],
            &["SET", "a", "1", "EX", "0"],
            &["SET", "a", "1", "EX", "-1"],
            &["SET", "a", "1", "EX", "abc"],
            &["SET", "a", "1", "XX", "1"],
            &["SET", "a", "1", "EX", "1", "PX", "1"],
        ] {
            assert!(Command::from_frame(request(bad)).is_err(), "{bad:?}");
        }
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

    #[tokio::test]
    async fn set_get_del() {
        let db = Db::new();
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

    #[tokio::test]
    async fn ping_and_echo() {
        let db = Db::new();
        let run = |args: &[&str]| Command::from_frame(request(args)).unwrap().apply(&db);

        assert_eq!(run(&["PING"]), Frame::Simple("PONG".into()));
        assert_eq!(run(&["PING", "hi"]), Frame::Bulk(Bytes::from("hi")));
        assert_eq!(run(&["ECHO", "yo"]), Frame::Bulk(Bytes::from("yo")));
    }

    #[tokio::test]
    async fn del_and_exists_count_every_key() {
        let db = Db::new();
        for key in ["a", "b", "c"] {
            let set = Command::from_frame(request(&["SET", key, "1"])).unwrap();
            set.apply(&db);
        }

        let exists = Command::from_frame(request(&["EXISTS", "a", "a", "z"])).unwrap();
        assert_eq!(exists.apply(&db), Frame::Integer(2));

        let del = Command::from_frame(request(&["DEL", "a", "b", "z"])).unwrap();
        assert_eq!(del.apply(&db), Frame::Integer(2));

        let exists = Command::from_frame(request(&["EXISTS", "a", "b", "c"])).unwrap();
        assert_eq!(exists.apply(&db), Frame::Integer(1));
    }

    #[test]
    fn wrong_number_of_arguments() {
        for args in [
            &["PING", "a", "b"][..],
            &["ECHO"],
            &["ECHO", "a", "b"],
            &["GET", "a", "b"],
            &["SET", "a"],
            &["DEL"],
            &["EXISTS"],
        ] {
            let err = Command::from_frame(request(args)).unwrap_err();
            assert!(err.contains("wrong number of arguments"), "{args:?}: {err}");
        }
    }

    #[test]
    fn arguments_must_be_bulk_strings() {
        let frame = Frame::Array(vec![Frame::Bulk(Bytes::from("GET")), Frame::Integer(1)]);
        let err = Command::from_frame(frame).unwrap_err();
        assert_eq!(err, "ERR Protocol error: expected bulk string");
    }

    #[test]
    fn keys_must_be_utf8() {
        let frame = Frame::Array(vec![
            Frame::Bulk(Bytes::from("GET")),
            Frame::Bulk(Bytes::from_static(&[0xff, 0xfe])),
        ]);
        let err = Command::from_frame(frame).unwrap_err();
        assert_eq!(err, "ERR key is not valid utf-8");
    }
}
