use std::sync::Arc;

use tokio::net::TcpListener;
use tokio::sync::Semaphore;

use crate::cmd::Command;
use crate::connection::Connection;
use crate::db::{Db, DbDropGuard};
use crate::frame::Frame;

const MAX_CONNECTIONS: usize = 250;

struct Listener {
    listener: TcpListener,
    db_guard: DbDropGuard,
    limit_connections: Arc<Semaphore>,
}

struct Handler {
    connection: Connection,
    db: Db,
}

pub async fn run(listener: TcpListener) {
    let mut server = Listener {
        listener,
        db_guard: DbDropGuard::new(),
        limit_connections: Arc::new(Semaphore::new(MAX_CONNECTIONS)),
    };

    if let Err(err) = server.run().await {
        eprintln!("failed to accept connection: {err}");
    }
}

impl Listener {
    async fn run(&mut self) -> crate::Result<()> {
        loop {
            // wait for a free slot first, so extra clients queue up in the kernel backlog
            let permit = self.limit_connections.clone().acquire_owned().await?;
            let (socket, _) = self.listener.accept().await?;

            let mut handler = Handler {
                connection: Connection::new(socket),
                db: self.db_guard.db(),
            };

            tokio::spawn(async move {
                if let Err(err) = handler.run().await {
                    eprintln!("connection error: {err}");
                }
                drop(permit);
            });
        }
    }
}

impl Handler {
    async fn run(&mut self) -> crate::Result<()> {
        while let Some(frame) = self.connection.read_frame().await? {
            let response = match Command::from_frame(frame) {
                Ok(cmd) => cmd.apply(&self.db),
                Err(msg) => Frame::Error(msg),
            };
            self.connection.write_frame(&response).await?;
        }
        Ok(())
    }
}