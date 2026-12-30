//! Daemon assembly: singleton lock, Unix socket server with peer-credential
//! checks, and the coordinator thread.

mod admission;
mod coordinator;
pub mod nvml;
mod probe;
mod queue;
mod views;
mod watcher;

use std::fs;
use std::io::Write;
use std::os::unix::io::AsRawFd;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use tokio::io::AsyncReadExt;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};

use crate::config::Config;
use crate::db;
use crate::paths::Paths;
use crate::protocol::{self, ErrorBody, Op, Reply, Request, Response, error_codes};

use coordinator::{Coordinator, Msg};

pub fn run(paths: Paths) -> Result<()> {
    // Workers and artifacts must never be group/world readable, and runner
    // children must not inherit daemon descriptors (Rust opens everything
    // close-on-exec; umask covers created files and the socket).
    unsafe {
        libc::umask(0o077);
        // Runners are detached children; auto-reap them.
        libc::signal(libc::SIGCHLD, libc::SIG_IGN);
    }
    let config = Config::load(&paths.config_file)?;
    paths.ensure_dirs()?;

    // Advisory singleton lock in the stable state directory, acquired before
    // touching the socket. Held (leaked) for the daemon's whole life.
    let mut lock_file = fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(paths.daemon_lock())
        .with_context(|| format!("opening {}", paths.daemon_lock().display()))?;
    let rc = unsafe { libc::flock(lock_file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc != 0 {
        bail!(
            "another mlqd instance holds {} — only one daemon may run",
            paths.daemon_lock().display()
        );
    }
    let _ = lock_file.set_len(0);
    let _ = writeln!(lock_file, "{}", std::process::id());

    let mut conn = db::open(&paths.db())?;
    let rekeyed = db::rekey_similar(&mut conn)?;
    if rekeyed > 0 {
        tracing::info!("re-keyed {rekeyed} jobs' command history under the current masking");
    }
    let forgotten = db::forget_unlearnable(&conn)?;
    if forgotten > 0 {
        tracing::info!("forgot {forgotten} resource samples of cancelled, stalled or idle runs");
    }
    tracing::info!(
        "mlqd {} starting (db {}, socket {})",
        env!("CARGO_PKG_VERSION"),
        paths.db().display(),
        paths.socket().display()
    );

    // We hold the singleton lock, so any existing socket file is confirmed
    // stale; a socket path alone is never proof of a live daemon.
    match fs::remove_file(paths.socket()) {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => return Err(err).context("removing stale socket"),
    }

    // One thread: it only frames requests for the coordinator, and more would
    // wake each other for every one.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(serve(paths, config, conn))?;
    // The lock file descriptor is dropped here, on clean shutdown only.
    drop(lock_file);
    Ok(())
}

async fn serve(paths: Paths, config: Config, conn: rusqlite::Connection) -> Result<()> {
    let listener = UnixListener::bind(paths.socket())
        .with_context(|| format!("binding {}", paths.socket().display()))?;

    let (tx, rx) = mpsc::channel::<Msg>(1024);
    let coordinator = Coordinator::new(conn, config.clone(), paths.clone())?;
    // Handed to every connection so a subscription learns about committed
    // changes without polling; the sender lives on the coordinator thread and
    // its drop is what ends the streams at shutdown.
    let revisions = coordinator.revisions();
    // The coordinator paces its own reconcile/schedule passes: when an attempt
    // or a request wakes it, and on a timer only for what announces nothing.
    let runtime = tokio::runtime::Handle::current();
    let coordinator_thread = std::thread::Builder::new()
        .name("coordinator".into())
        .spawn(move || coordinator.run(rx, runtime))?;

    let connections = Arc::new(Semaphore::new(config.max_connections));
    let serving = Serving {
        tx: tx.clone(),
        revisions,
        // Streams outlive a request/response turn, so they get a strict share of
        // the connection budget: a crowd of subscribers can never starve
        // control-plane clients like `mlq submit`.
        subscriptions: Arc::new(Semaphore::new(max_subscriptions(&config))),
        config: config.clone(),
    };
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut sigint = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (stream, _) = match accepted {
                    Ok(pair) => pair,
                    Err(err) => {
                        tracing::warn!("accept failed: {err}");
                        continue;
                    }
                };
                let Ok(permit) = connections.clone().try_acquire_owned() else {
                    // Over the connection limit: drop the connection; clients
                    // retry with backoff.
                    continue;
                };
                let serving = serving.clone();
                tokio::spawn(async move {
                    let _permit = permit;
                    if let Err(err) = handle_connection(stream, serving).await {
                        tracing::debug!("connection ended: {err:#}");
                    }
                });
            }
            _ = sigterm.recv() => break,
            _ = sigint.recv() => break,
        }
    }

    tracing::info!("shutting down (workers keep running; restart adopts them)");
    let _ = tx.send(Msg::Shutdown).await;
    drop(tx);
    let _ = tokio::task::spawn_blocking(move || coordinator_thread.join()).await;
    let _ = fs::remove_file(paths.socket());
    Ok(())
}

/// Everything a connection task needs, cloned once per accepted connection.
#[derive(Clone)]
struct Serving {
    tx: mpsc::Sender<Msg>,
    config: Config,
    /// Wakes streaming connections when committed state changes.
    revisions: watch::Receiver<i64>,
    /// Streams hold their slot for as long as the peer stays connected, so they
    /// are budgeted separately from ordinary request/response connections.
    subscriptions: Arc<Semaphore>,
}

/// Streams get a strict quarter of the connection budget, leaving headroom for
/// request/response clients whatever a crowd of subscribers does.
fn max_subscriptions(config: &Config) -> usize {
    (config.max_connections / 4)
        .max(1)
        .min(config.max_connections.saturating_sub(1))
}

async fn handle_connection(stream: UnixStream, serving: Serving) -> Result<()> {
    let Serving {
        tx,
        config,
        revisions,
        subscriptions,
    } = serving;
    // Reject a different UID before parsing anything.
    let cred = stream.peer_cred().context("reading peer credentials")?;
    let euid = unsafe { libc::geteuid() };
    if cred.uid() != euid {
        bail!(
            "rejecting connection from uid {} (daemon runs as {euid})",
            cred.uid()
        );
    }

    let idle = Duration::from_millis(config.idle_timeout_ms.max(1_000));
    let (mut reader, mut writer) = stream.into_split();
    loop {
        let frame = match tokio::time::timeout(
            idle,
            protocol::read_frame(&mut reader, config.max_frame_bytes),
        )
        .await
        {
            Err(_) => break, // idle timeout
            Ok(Ok(None)) => break,
            Ok(Ok(Some(frame))) => frame,
            Ok(Err(err)) => {
                // Oversized or broken frame: report once, then close — the
                // stream is no longer in sync.
                let response = Response {
                    request_id: String::new(),
                    reply: None,
                    error: Some(ErrorBody {
                        code: error_codes::MALFORMED_REQUEST.to_string(),
                        message: err.to_string(),
                    }),
                };
                let bytes = serde_json::to_vec(&response)?;
                let _ = protocol::write_frame(&mut writer, &bytes, config.max_frame_bytes).await;
                break;
            }
        };

        let response = match serde_json::from_slice::<Request>(&frame) {
            Ok(request) if matches!(request.op, Op::Subscribe | Op::SubscribeJob { .. }) => {
                match subscriptions.clone().try_acquire_owned() {
                    // One subscribe ends the request/response loop: the rest of
                    // this connection is a stream, with no idle timeout.
                    Ok(permit) => {
                        return stream_updates(
                            reader, writer, tx, config, request, revisions, permit,
                        )
                        .await;
                    }
                    // Refuse in words: a silently dropped connection is
                    // indistinguishable from a dead daemon.
                    Err(_) => Response {
                        request_id: request.request_id,
                        reply: None,
                        error: Some(ErrorBody {
                            code: error_codes::TOO_MANY_SUBSCRIPTIONS.to_string(),
                            message: format!(
                                "all {} subscription slots are in use; retry shortly",
                                max_subscriptions(&config)
                            ),
                        }),
                    },
                }
            }
            Ok(request) => match ask(&tx, request).await {
                Some(response) => response,
                None => break, // coordinator gone: shutting down
            },
            Err(err) => Response {
                request_id: String::new(),
                reply: None,
                error: Some(ErrorBody {
                    code: error_codes::MALFORMED_REQUEST.to_string(),
                    message: format!("invalid request JSON: {err}"),
                }),
            },
        };
        let bytes = serde_json::to_vec(&response)?;
        protocol::write_frame(&mut writer, &bytes, config.max_frame_bytes).await?;
    }
    Ok(())
}

/// Hand one request to the coordinator and wait for its response. `None` means
/// the coordinator is gone (shutdown), which ends the connection.
async fn ask(tx: &mpsc::Sender<Msg>, request: Request) -> Option<Response> {
    let (reply_tx, reply_rx) = oneshot::channel();
    tx.send(Msg::Request {
        request: Box::new(request),
        reply: reply_tx,
    })
    .await
    .ok()?;
    reply_rx.await.ok()
}

/// Share subscription budgets, framing and slow-reader handling for queue
/// snapshots and job event streams. Only durable job cursors drive replay;
/// watch revisions are wakeups, never a substitute for the event log.
async fn stream_updates(
    mut reader: OwnedReadHalf,
    mut writer: OwnedWriteHalf,
    tx: mpsc::Sender<Msg>,
    config: Config,
    mut request: Request,
    mut revisions: watch::Receiver<i64>,
    // Released when the stream ends, which is what frees the slot for the next
    // subscriber.
    _permit: OwnedSemaphorePermit,
) -> Result<()> {
    // The read timeout is deliberately absent from this loop — an idle queue is
    // the normal case for a subscriber. A write that stalls this long, however,
    // means the peer stopped reading without closing, and its slot must not be
    // held forever.
    let write_timeout = Duration::from_millis(config.idle_timeout_ms.max(1_000));
    let mut sent: Option<Vec<u8>> = None;
    let mut first = true;
    let mut probe = [0u8; 64];
    loop {
        // Consume the revision BEFORE querying. A change while the request is
        // queued or the response is written must rearm changed(), not get
        // swallowed by marking the revision after the snapshot.
        revisions.mark_unchanged();
        let Some(mut response) = ask(&tx, request.clone()).await else {
            return Ok(());
        };
        let failed = response.error.is_some();
        let mut bytes = serde_json::to_vec(&response)?;
        // A large job specification can leave less space for events. Shrink
        // only the bounded page and retain its cursor; the omitted suffix is
        // fetched immediately, rather than discarded or accumulated.
        while bytes.len() > config.max_frame_bytes as usize {
            let Some(Reply::JobUpdate(update)) = response.reply.as_mut() else {
                break;
            };
            if update.events.len() <= 1 {
                break;
            }
            update.events.truncate(update.events.len() / 2);
            update.cursor = update.events.last().expect("nonempty page").id;
            update.has_more = true;
            bytes = serde_json::to_vec(&response)?;
        }
        let (send, has_more) = match response.reply.as_ref() {
            Some(Reply::JobUpdate(update)) => {
                if let Op::SubscribeJob { after, .. } = &mut request.op {
                    *after = Some(update.cursor);
                }
                // Global queue revisions may wake us, but no unrelated job
                // or quiet-queue snapshot is ever put on this wire.
                (first || !update.events.is_empty(), update.has_more)
            }
            _ => (sent.as_deref() != Some(bytes.as_slice()), false),
        };
        if send {
            tokio::time::timeout(
                write_timeout,
                protocol::write_frame(&mut writer, &bytes, config.max_frame_bytes),
            )
            .await
            .map_err(|_| anyhow::anyhow!("subscriber stopped reading"))??;
            if !matches!(request.op, Op::SubscribeJob { .. }) {
                sent = Some(bytes);
            }
        }
        // A rejected subscribe (unsupported protocol version) is reported once
        // and never becomes a stream.
        if failed {
            return Ok(());
        }
        first = false;
        if has_more {
            // Backlog pages drain without another watch wake or client request.
            continue;
        }

        tokio::select! {
            // Err means the coordinator dropped its sender: the daemon is
            // shutting down, so close the stream cleanly.
            changed = revisions.changed() => if changed.is_err() { return Ok(()) },
            // Nothing further is read from a subscription; this only detects
            // the peer going away (or desynchronising the stream by sending).
            read = reader.read(&mut probe) => {
                if let Ok(count) = read
                    && count > 0
                {
                    tracing::debug!("subscriber sent {count} unexpected bytes; closing");
                }
                return Ok(());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subscription_budget_always_reserves_a_control_connection() {
        for max_connections in [1, 2, 3, 4, 64] {
            let config = Config {
                max_connections,
                ..Config::default()
            };
            assert!(max_subscriptions(&config) < max_connections);
        }
        assert_eq!(max_subscriptions(&Config::default()), 16);
    }
}
