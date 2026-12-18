use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, broadcast, mpsc};
use tokio::time;

use crate::cmd::Command;
use crate::connection::Connection;
use crate::db::{Db, DbDropGuard};
use crate::frame::Frame;
use crate::shutdown::Shutdown;

const MAX_CONNECTIONS: usize = 250;
// How long a connection may stay silent, or refuse to read replies, before it is closed.
const IO_TIMEOUT: Duration = Duration::from_secs(5 * 60);

struct Listener {
    listener: TcpListener,
    db_guard: DbDropGuard,
    limit_connections: Arc<Semaphore>,
    notify_shutdown: broadcast::Sender<()>,
    shutdown_complete_tx: mpsc::Sender<()>,
}

struct Handler {
    connection: Connection,
    db: Db,
    shutdown: Shutdown,
    // never used, only dropped: tells the server this connection is done
    _shutdown_complete: mpsc::Sender<()>,
}

pub async fn run(listener: TcpListener, shutdown: impl Future) {
    run_with_limit(listener, shutdown, MAX_CONNECTIONS).await;
}

// Same as `run`, with a custom cap on concurrent connections (used by the tests).
pub async fn run_with_limit(listener: TcpListener, shutdown: impl Future, max_connections: usize) {
    let (notify_shutdown, _) = broadcast::channel(1);
    let (shutdown_complete_tx, mut shutdown_complete_rx) = mpsc::channel(1);

    let mut server = Listener {
        listener,
        db_guard: DbDropGuard::new(),
        limit_connections: Arc::new(Semaphore::new(max_connections)),
        notify_shutdown,
        shutdown_complete_tx,
    };

    tokio::select! {
        res = server.run() => {
            if let Err(err) = res {
                eprintln!("failed to accept connection: {err}");
            }
        }
        _ = shutdown => {
            eprintln!("shutting down");
        }
    }

    let Listener {
        notify_shutdown,
        shutdown_complete_tx,
        ..
    } = server;

    // dropping the sender wakes every handler, they then drop their senders
    drop(notify_shutdown);
    drop(shutdown_complete_tx);
    let _ = shutdown_complete_rx.recv().await;
}

impl Listener {
    async fn run(&mut self) -> crate::Result<()> {
        loop {
            // wait for a free slot first, so extra clients queue up in the kernel backlog
            let permit = self.limit_connections.clone().acquire_owned().await?;
            let socket = self.accept().await?;

            let mut handler = Handler {
                connection: Connection::new(socket),
                db: self.db_guard.db(),
                shutdown: Shutdown::new(self.notify_shutdown.subscribe()),
                _shutdown_complete: self.shutdown_complete_tx.clone(),
            };

            tokio::spawn(async move {
                if let Err(err) = handler.run().await {
                    eprintln!("connection error: {err}");
                }
                drop(permit);
            });
        }
    }

    // Retries with a growing delay, because failures like running out of file
    // descriptors usually go away once other connections close.
    async fn accept(&self) -> crate::Result<TcpStream> {
        let mut backoff = 1;

        loop {
            match self.listener.accept().await {
                Ok((socket, _)) => return Ok(socket),
                Err(err) if backoff > 64 => return Err(err.into()),
                Err(err) => eprintln!("accept failed, retrying in {backoff}s: {err}"),
            }

            time::sleep(Duration::from_secs(backoff)).await;
            backoff *= 2;
        }
    }
}

impl Handler {
    async fn run(&mut self) -> crate::Result<()> {
        while !self.shutdown.is_shutdown() {
            let maybe_frame = tokio::select! {
                res = time::timeout(IO_TIMEOUT, self.connection.read_frame()) => match res {
                    Ok(frame) => frame?,
                    Err(_elapsed) => return Ok(()),
                },
                _ = self.shutdown.recv() => return Ok(()),
            };

            let Some(frame) = maybe_frame else {
                return Ok(());
            };

            let response = match Command::from_frame(frame) {
                Ok(cmd) => cmd.apply(&self.db),
                Err(msg) => Frame::Error(msg),
            };

            // a client that stopped reading must not keep the whole server from shutting down
            tokio::select! {
                biased;
                res = time::timeout(IO_TIMEOUT, self.connection.write_frame(&response)) => match res {
                    Ok(written) => written?,
                    Err(_elapsed) => return Ok(()),
                },
                _ = self.shutdown.recv() => return Ok(()),
            }
        }
        Ok(())
    }
}
