use std::collections::{HashMap, HashSet, VecDeque};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader, Lines};
use tokio::process::Child;
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio::task::JoinHandle;

use super::client::{ExtensionLoad, HostIo, SpawnFn};
use super::error::{RpcError, SourceError};
use super::{Notification, ProgressTx};

pub(super) const CAPACITY: usize = 128;

#[derive(Clone)]
pub(super) enum Registration {
    Load(ExtensionLoad),
    Unload(String),
}

pub(super) struct Rpc {
    pub id: u64,
    pub method: String,
    pub params: Value,
    pub registration: Option<Registration>,
    pub reply: oneshot::Sender<Result<Value, SourceError>>,
    pub progress: Option<ProgressTx>,
}

pub(super) enum Command {
    Call(Rpc),
    Cancel(u64),
    Refresh,
    Running(oneshot::Sender<bool>),
    Remember(ExtensionLoad),
}

pub(super) fn disconnected() -> SourceError {
    SourceError::Io {
        host_unreachable: true,
    }
}

fn writer_full() -> SourceError {
    SourceError::Other("extension host writer queue is full".to_owned())
}

struct Pending {
    reply: oneshot::Sender<Result<Value, SourceError>>,
    progress: Option<ProgressTx>,
}

struct Connection {
    reader: Lines<BufReader<Box<dyn AsyncRead + Unpin + Send>>>,
    frames: mpsc::Sender<Vec<u8>>,
    writer: JoinHandle<()>,
    child: Option<Child>,
    pending: HashMap<u64, Pending>,
    replaying: HashSet<u64>,
    queued: VecDeque<Rpc>,
}

impl Connection {
    fn open(io: HostIo, replay: Vec<(u64, Vec<u8>)>) -> Self {
        let (frames, receiver) = mpsc::channel(CAPACITY);
        let mut replaying = HashSet::with_capacity(replay.len());
        let mut replay_frames = Vec::with_capacity(replay.len());
        for (id, bytes) in replay {
            replaying.insert(id);
            replay_frames.push(bytes);
        }
        Self {
            reader: BufReader::new(io.stdout).lines(),
            frames,
            writer: tokio::spawn(write_frames(io.stdin, receiver, replay_frames)),
            child: io.child,
            pending: HashMap::new(),
            replaying,
            queued: VecDeque::new(),
        }
    }

    fn is_idle(&self) -> bool {
        self.pending.values().all(|rpc| rpc.reply.is_closed())
            && self.replaying.is_empty()
            && self.queued.is_empty()
    }

    fn is_full(&self) -> bool {
        if self.replaying.is_empty() {
            self.frames.capacity() == 0 || self.pending.len() >= CAPACITY
        } else {
            self.queued.len() >= CAPACITY
        }
    }

    async fn drain(&mut self, notifications: &broadcast::Sender<Notification>) {
        while !self.pending.is_empty() || !self.replaying.is_empty() || !self.queued.is_empty() {
            let Ok(Some(line)) = self.reader.next_line().await else {
                break;
            };
            if !self.handle_line(&line, notifications) {
                break;
            }
        }
    }

    async fn retire(mut self, notifications: &broadcast::Sender<Notification>) {
        let timed_out = tokio::time::timeout(Duration::from_secs(120), self.drain(notifications))
            .await
            .is_err();
        let error = if timed_out {
            SourceError::Other("APK host refresh timed out after 120 seconds".to_owned())
        } else {
            disconnected()
        };
        for (_, pending) in self.pending.drain() {
            let _ = pending.reply.send(Err(error.clone()));
        }
        for rpc in self.queued.drain(..) {
            let _ = rpc.reply.send(Err(error.clone()));
        }
        self.writer.abort();
        if let Some(mut child) = self.child.take() {
            stop_child(&mut child).await;
        }
    }

    fn call(&mut self, rpc: Rpc) -> bool {
        if !self.replaying.is_empty() {
            if self.frames.is_closed() {
                return false;
            }
            if self.queued.len() >= CAPACITY {
                let _ = rpc.reply.send(Err(writer_full()));
            } else {
                self.queued.push_back(rpc);
            }
            return true;
        }
        self.send(rpc)
    }

    fn send(&mut self, rpc: Rpc) -> bool {
        let Rpc {
            id,
            method,
            mut params,
            reply,
            progress,
            ..
        } = rpc;
        if let Some(progress_params) = params.as_object_mut()
            && progress.is_some()
        {
            progress_params.insert("progressToken".to_owned(), json!(id));
        }
        match self.frames.try_send(frame(id, &method, &params)) {
            Ok(()) => {
                self.pending.insert(id, Pending { reply, progress });
                true
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                let _ = reply.send(Err(writer_full()));
                true
            }
            Err(mpsc::error::TrySendError::Closed(_)) => false,
        }
    }

    fn flush_queued(&mut self) -> bool {
        while let Some(rpc) = self.queued.pop_front() {
            if rpc.reply.is_closed() {
                continue;
            }
            if !self.send(rpc) {
                return false;
            }
        }
        true
    }

    fn handle_line(&mut self, line: &str, notifications: &broadcast::Sender<Notification>) -> bool {
        let Ok(value) = serde_json::from_str::<Value>(line) else {
            return true;
        };
        if let Some(method) = value.get("method").and_then(Value::as_str) {
            if value.get("id").is_none()
                && let Some(notification) = Notification::from_rpc(method, value.get("params"))
            {
                if let Notification::Progress {
                    progress_token,
                    percent,
                } = &notification
                    && let Some(progress) = self
                        .pending
                        .get(progress_token)
                        .and_then(|rpc| rpc.progress.as_ref())
                {
                    let _ = progress.try_send(*percent);
                }
                let _ = notifications.send(notification);
            }
            return true;
        }
        if let Some(id) = value.get("id").and_then(Value::as_u64) {
            if self.replaying.remove(&id) {
                if self.replaying.is_empty() {
                    return self.flush_queued();
                }
                return true;
            }
            if let Some(pending) = self.pending.remove(&id) {
                let result = if let Some(error) = value.get("error") {
                    Err(
                        serde_json::from_value::<RpcError>(error.clone()).map_or_else(
                            |parse| SourceError::Other(parse.to_string()),
                            RpcError::into_source_error,
                        ),
                    )
                } else {
                    Ok(value.get("result").cloned().unwrap_or(Value::Null))
                };
                let _ = pending.reply.send(result);
            }
        }
        true
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.writer.abort();
        if let Some(mut child) = self.child.take() {
            tokio::spawn(async move {
                stop_child(&mut child).await;
            });
        }
    }
}

async fn stop_child(child: &mut Child) {
    if tokio::time::timeout(Duration::from_secs(2), child.wait())
        .await
        .is_err()
    {
        let _ = child.kill().await;
    }
}

async fn write_frames(
    mut stdin: Box<dyn AsyncWrite + Unpin + Send>,
    mut frames: mpsc::Receiver<Vec<u8>>,
    replay: Vec<Vec<u8>>,
) {
    for frame in replay {
        if !write_frame(&mut stdin, &frame).await {
            return;
        }
    }
    while let Some(frame) = frames.recv().await {
        if !write_frame(&mut stdin, &frame).await {
            return;
        }
    }
}

async fn write_frame(stdin: &mut (dyn AsyncWrite + Unpin + Send), frame: &[u8]) -> bool {
    tokio::time::timeout(Duration::from_secs(30), async {
        stdin.write_all(frame).await?;
        stdin.flush().await
    })
    .await
    .is_ok_and(|result| result.is_ok())
}

fn frame(id: u64, method: &str, params: &Value) -> Vec<u8> {
    let mut frame = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params})
        .to_string()
        .into_bytes();
    frame.push(b'\n');
    frame
}

struct HostActor {
    spawn: SpawnFn,
    extensions: Vec<ExtensionLoad>,
    connection: Option<Connection>,
}

enum Event {
    Command(Option<Command>),
    Line(String),
    Closed,
    Idle,
}

pub(super) async fn run(
    spawn: SpawnFn,
    mut commands: mpsc::UnboundedReceiver<Command>,
    notifications: broadcast::Sender<Notification>,
    idle_timeout: Duration,
) {
    let mut actor = HostActor {
        spawn,
        extensions: Vec::new(),
        connection: None,
    };
    let mut idle_deadline: Option<tokio::time::Instant> = None;
    loop {
        let event = if let Some(connection) = &mut actor.connection {
            if !idle_timeout.is_zero() && connection.is_idle() {
                idle_deadline.get_or_insert_with(|| tokio::time::Instant::now() + idle_timeout);
            } else {
                idle_deadline = None;
            }
            let idle = async {
                match idle_deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                command = commands.recv() => Event::Command(command),
                line = connection.reader.next_line() => match line {
                    Ok(Some(line)) => Event::Line(line),
                    _ => Event::Closed,
                },
                _ = &mut connection.writer => Event::Closed,
                () = idle => Event::Idle,
            }
        } else {
            idle_deadline = None;
            Event::Command(commands.recv().await)
        };
        match event {
            Event::Command(Some(command)) => {
                if matches!(command, Command::Refresh) {
                    idle_deadline = None;
                }
                actor.handle(command, &notifications).await;
            }
            Event::Command(None) => break,
            Event::Closed | Event::Idle => {
                actor.connection = None;
                idle_deadline = None;
            }
            Event::Line(line) => {
                if let Some(connection) = &mut actor.connection
                    && !connection.handle_line(&line, &notifications)
                {
                    actor.connection = None;
                }
            }
        }
    }
}

impl HostActor {
    async fn handle(&mut self, command: Command, notifications: &broadcast::Sender<Notification>) {
        match command {
            Command::Call(rpc) => self.call(rpc).await,
            Command::Cancel(id) => {
                if let Some(connection) = &mut self.connection {
                    connection.queued.retain(|rpc| rpc.id != id);
                    if let Some(pending) = connection.pending.get_mut(&id) {
                        pending.progress = None;
                    }
                }
            }
            Command::Refresh => {
                if let Some(connection) = self.connection.take() {
                    connection.retire(notifications).await;
                    if let Err(error) = self.start(None).await {
                        eprintln!("Could not restart APK host after settings change: {error}");
                    }
                }
            }
            Command::Running(reply) => {
                let _ = reply.send(self.connection.is_some());
            }
            Command::Remember(extension) => {
                if !self.extensions.contains(&extension) {
                    self.extensions.push(extension);
                }
            }
        }
    }

    async fn start(&mut self, loading: Option<&ExtensionLoad>) -> std::io::Result<()> {
        let io = (self.spawn)().await?;
        let replay = self
            .extensions
            .iter()
            .filter(|extension| Some(*extension) != loading)
            .zip((1..).step_by(2))
            .map(|(extension, id)| {
                (
                    id,
                    frame(
                        id,
                        "ext.load",
                        &json!({
                            "jarPath": extension.jar_path,
                            "className": extension.class_name,
                        }),
                    ),
                )
            })
            .collect();
        self.connection = Some(Connection::open(io, replay));
        Ok(())
    }

    async fn call(&mut self, rpc: Rpc) {
        if rpc.reply.is_closed() {
            return;
        }
        if self.connection.as_ref().is_some_and(Connection::is_full) {
            let _ = rpc.reply.send(Err(writer_full()));
            return;
        }
        let mut loading = None;
        match &rpc.registration {
            Some(Registration::Load(extension)) => {
                if !self.extensions.contains(extension) {
                    self.extensions.push(extension.clone());
                }
                loading = Some(extension);
            }
            Some(Registration::Unload(jar_path)) => {
                self.extensions
                    .retain(|extension| extension.jar_path != *jar_path);
                if self.connection.is_none() {
                    let _ = rpc.reply.send(Ok(Value::Null));
                    return;
                }
            }
            None => {}
        }
        if self.connection.is_none() && self.start(loading).await.is_err() {
            let _ = rpc.reply.send(Err(disconnected()));
            return;
        }
        if let Some(connection) = &mut self.connection
            && !rpc.reply.is_closed()
            && !connection.call(rpc)
        {
            self.connection = None;
        }
    }
}
