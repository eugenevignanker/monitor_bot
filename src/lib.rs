use std::{
    collections::{HashMap, HashSet, VecDeque},
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, Result, anyhow};
use futures_util::StreamExt;
use matrix_sdk::{
    Client, Room, SessionMeta, SessionTokens,
    authentication::matrix::MatrixSession,
    config::SyncSettings,
    encryption::verification::SasVerification,
    ruma::{
        OwnedDeviceId, OwnedRoomId, OwnedUserId,
        events::{
            key::verification::{
                request::ToDeviceKeyVerificationRequestEvent,
                start::ToDeviceKeyVerificationStartEvent,
            },
            room::{
                member::{MembershipState, StrippedRoomMemberEvent},
                message::{MessageType, OriginalSyncRoomMessageEvent, RoomMessageEventContent},
            },
        },
    },
};
use serde::Deserialize;
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, BufReader},
    process::{Child, Command},
    sync::{mpsc, oneshot},
    time::Instant,
};

#[derive(Debug, Clone)]
pub struct BotConfig {
    pub homeserver_url: String,
    pub user_id: OwnedUserId,
    pub device_id: OwnedDeviceId,
    pub access_token: String,
    pub store_path: PathBuf,
    pub store_passphrase: Option<String>,
}

pub struct MatrixBot {
    client: Client,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MonitorConfig {
    pub matrix: MatrixMonitorConfig,
    pub monitor: ProcessMonitorConfig,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MatrixMonitorConfig {
    pub homeserver_url: String,
    pub user_id: OwnedUserId,
    pub device_id: OwnedDeviceId,
    pub access_token: String,
    pub room_id: OwnedRoomId,
    #[serde(default = "default_store_path")]
    pub store_path: PathBuf,
    #[serde(default)]
    pub store_passphrase: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ProcessMonitorConfig {
    pub program: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub working_dir: Option<PathBuf>,
    #[serde(default)]
    pub env: HashMap<String, String>,
    #[serde(default)]
    pub extra_logs: Vec<PathBuf>,
    #[serde(default = "default_tail_lines")]
    pub tail_lines: usize,
    #[serde(default = "default_restart_delay_secs")]
    pub restart_delay_secs: u64,
    #[serde(default = "default_command_prefix")]
    pub command_prefix: String,
    #[serde(default)]
    pub allowed_senders: Option<Vec<OwnedUserId>>,
}

fn default_store_path() -> PathBuf {
    PathBuf::from("./matrix_store")
}

fn default_tail_lines() -> usize {
    10
}

fn default_restart_delay_secs() -> u64 {
    2
}

fn default_command_prefix() -> String {
    "!".to_owned()
}

enum StreamKind {
    Stdout,
    Stderr,
}

struct LineEvent {
    kind: StreamKind,
    line: String,
}

struct ChildHandle {
    child: Child,
    pid: u32,
}

enum MonitorCommand {
    Status { respond_to: oneshot::Sender<String> },
    Logs { respond_to: oneshot::Sender<String> },
    Stop { respond_to: oneshot::Sender<String> },
    Restart { respond_to: oneshot::Sender<String> },
}

impl MatrixBot {
    pub async fn login_with_access_token(cfg: &BotConfig) -> Result<Self> {
        let client_builder = Client::builder().homeserver_url(cfg.homeserver_url.clone());
        let client_builder =
            client_builder.sqlite_store(cfg.store_path.clone(), cfg.store_passphrase.as_deref());

        let client = client_builder
            .build()
            .await
            .context("failed to build matrix client")?;

        let session = MatrixSession {
            meta: SessionMeta {
                user_id: cfg.user_id.clone(),
                device_id: cfg.device_id.clone(),
            },
            tokens: SessionTokens {
                access_token: cfg.access_token.clone(),
                refresh_token: None,
            },
        };

        client
            .restore_session(session)
            .await
            .context("failed to restore matrix session from access token")?;

        Ok(Self { client })
    }

    fn spawn_sas_auto_confirm(
        client: Client,
        sas: SasVerification,
        flow_id: String,
        active_sas_flows: Arc<Mutex<HashSet<String>>>,
    ) {
        tokio::spawn(async move {
            if !sas.we_started() {
                if let Err(err) = sas.accept().await {
                    eprintln!("failed to accept SAS verification {flow_id}: {err}");
                    if let Ok(mut flows) = active_sas_flows.lock() {
                        flows.remove(&flow_id);
                    }
                    return;
                }
            }

            let mut changes = sas.changes();
            let mut confirmed = false;

            while let Some(state) = changes.next().await {
                match state {
                    matrix_sdk::encryption::verification::SasState::KeysExchanged {
                        decimals,
                        ..
                    } => {
                        if confirmed {
                            continue;
                        }

                        println!(
                            "verification {flow_id}: SAS decimals are {:?} (auto-confirming)",
                            decimals
                        );

                        if let Err(err) = sas.confirm().await {
                            eprintln!("failed to confirm SAS verification {flow_id}: {err}");
                            break;
                        }

                        confirmed = true;
                    }
                    matrix_sdk::encryption::verification::SasState::Done { .. } => {
                        println!("verification {flow_id}: completed");
                        break;
                    }
                    matrix_sdk::encryption::verification::SasState::Cancelled(cancel_info) => {
                        eprintln!(
                            "verification {flow_id}: cancelled: {}",
                            cancel_info.reason()
                        );
                        break;
                    }
                    _ => {}
                }
            }

            if let Ok(mut flows) = active_sas_flows.lock() {
                flows.remove(&flow_id);
            }

            drop(client);
        });
    }

    async fn handle_verification_request_flow(
        client: Client,
        sender: OwnedUserId,
        flow_id: String,
        active_sas_flows: Arc<Mutex<HashSet<String>>>,
    ) {
        if let Ok(mut flows) = active_sas_flows.lock() {
            if !flows.insert(flow_id.clone()) {
                return;
            }
        }

        let maybe_request = client
            .encryption()
            .get_verification_request(&sender, &flow_id)
            .await;
        let Some(request) = maybe_request else {
            eprintln!("verification {flow_id}: request object not found for sender {sender}");
            if let Ok(mut flows) = active_sas_flows.lock() {
                flows.remove(&flow_id);
            }
            return;
        };

        if let Err(err) = request.accept().await {
            eprintln!("verification {flow_id}: failed to accept request: {err}");
            if let Ok(mut flows) = active_sas_flows.lock() {
                flows.remove(&flow_id);
            }
            return;
        }

        match request.start_sas().await {
            Ok(Some(sas)) => MatrixBot::spawn_sas_auto_confirm(
                client.clone(),
                sas,
                flow_id,
                active_sas_flows.clone(),
            ),
            Ok(None) => {
                if let Ok(mut flows) = active_sas_flows.lock() {
                    flows.remove(&flow_id);
                }
            }
            Err(err) => {
                eprintln!("verification {flow_id}: failed to start SAS: {err}");
                if let Ok(mut flows) = active_sas_flows.lock() {
                    flows.remove(&flow_id);
                }
            }
        }
    }

    async fn send_room_text(client: &Client, room_id: &OwnedRoomId, message: &str) -> Result<()> {
        if client.get_room(room_id).is_none() {
            let _ = client.join_room_by_id(room_id).await;
        }

        let room = client.get_room(room_id).ok_or_else(|| {
            anyhow!("room {room_id} is not known by this client, join/sync it first")
        })?;

        room.send(RoomMessageEventContent::text_plain(message))
            .await
            .context("failed to send room message")?;

        Ok(())
    }

    pub async fn run_monitor_bot(self, cfg: MonitorConfig) -> Result<()> {
        let control_room_id = cfg.matrix.room_id.clone();
        let own_user_id = cfg.matrix.user_id.clone();
        let command_prefix = cfg.monitor.command_prefix.clone();
        let allowed_senders: Option<HashSet<OwnedUserId>> = cfg
            .monitor
            .allowed_senders
            .clone()
            .map(|v| v.into_iter().collect());

        let monitor_tx = spawn_monitor_actor(
            self.client.clone(),
            control_room_id.clone(),
            cfg.monitor.clone(),
        );

        let active_sas_flows: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));

        self.client.add_event_handler({
            let active_sas_flows = active_sas_flows.clone();
            move |event: ToDeviceKeyVerificationRequestEvent, client: Client| {
                let active_sas_flows = active_sas_flows.clone();
                async move {
                    let flow_id = event.content.transaction_id.to_string();
                    MatrixBot::handle_verification_request_flow(
                        client,
                        event.sender,
                        flow_id,
                        active_sas_flows,
                    )
                    .await;
                }
            }
        });

        self.client.add_event_handler({
            let active_sas_flows = active_sas_flows.clone();
            move |event: ToDeviceKeyVerificationStartEvent, client: Client| {
                let active_sas_flows = active_sas_flows.clone();
                async move {
                    let flow_id = event.content.transaction_id.to_string();
                    let sender = event.sender;

                    if let Ok(mut flows) = active_sas_flows.lock() {
                        if !flows.insert(flow_id.clone()) {
                            return;
                        }
                    }

                    let maybe_sas = client
                        .encryption()
                        .get_verification(&sender, &flow_id)
                        .await
                        .and_then(|verification| verification.sas());

                    match maybe_sas {
                        Some(sas) => MatrixBot::spawn_sas_auto_confirm(
                            client.clone(),
                            sas,
                            flow_id,
                            active_sas_flows.clone(),
                        ),
                        None => {
                            eprintln!(
                                "verification {flow_id}: received start event but SAS object not found"
                            );
                            if let Ok(mut flows) = active_sas_flows.lock() {
                                flows.remove(&flow_id);
                            }
                        }
                    }
                }
            }
        });

        self.client.add_event_handler({
            let invite_user_id = own_user_id.clone();
            move |event: StrippedRoomMemberEvent, room: Room| async move {
                if event.state_key != invite_user_id {
                    return;
                }
                if event.content.membership != MembershipState::Invite {
                    return;
                }

                match room.join().await {
                    Ok(()) => println!("joined invited room {}", room.room_id()),
                    Err(err) => {
                        eprintln!("failed to join invited room {}: {err}", room.room_id())
                    }
                }
            }
        });

        self.client.add_event_handler({
            let active_sas_flows = active_sas_flows.clone();
            let monitor_tx = monitor_tx.clone();
            move |event: OriginalSyncRoomMessageEvent, room: Room, client: Client| {
                let active_sas_flows = active_sas_flows.clone();
                let monitor_tx = monitor_tx.clone();
                let allowed_senders = allowed_senders.clone();
                let command_prefix = command_prefix.clone();
                let control_room_id = control_room_id.clone();
                let own_user_id = own_user_id.clone();

                async move {
                    if room.room_id() != control_room_id {
                        return;
                    }

                    if event.sender == own_user_id {
                        return;
                    }

                    if let Some(allowed) = allowed_senders.as_ref() {
                        if !allowed.contains(&event.sender) {
                            return;
                        }
                    }

                    if let MessageType::VerificationRequest(_) = &event.content.msgtype {
                        MatrixBot::handle_verification_request_flow(
                            client,
                            event.sender.clone(),
                            event.event_id.to_string(),
                            active_sas_flows,
                        )
                        .await;
                        return;
                    }

                    let MessageType::Text(text) = &event.content.msgtype else {
                        return;
                    };

                    let body = text.body.trim();
                    if !body.starts_with(&command_prefix) {
                        return;
                    }

                    let reply = handle_monitor_command(body, &monitor_tx).await;
                    if let Err(err) =
                        MatrixBot::send_room_text(&client, &control_room_id, &reply).await
                    {
                        eprintln!("failed to send command reply: {err}");
                    }
                }
            }
        });

        self.client
            .sync(SyncSettings::default())
            .await
            .context("sync loop exited with error")?;

        Ok(())
    }
}

async fn handle_monitor_command(command_text: &str, tx: &mpsc::Sender<MonitorCommand>) -> String {
    let mut parts = command_text.split_whitespace();
    let command = parts.next().unwrap_or_default();

    match command {
        "!status" => {
            let (resp_tx, resp_rx) = oneshot::channel();
            if tx
                .send(MonitorCommand::Status {
                    respond_to: resp_tx,
                })
                .await
                .is_err()
            {
                return "monitor actor is not running".to_owned();
            }
            resp_rx
                .await
                .unwrap_or_else(|_| "failed to retrieve status".to_owned())
        }
        "!logs" => {
            let (resp_tx, resp_rx) = oneshot::channel();
            if tx
                .send(MonitorCommand::Logs {
                    respond_to: resp_tx,
                })
                .await
                .is_err()
            {
                return "monitor actor is not running".to_owned();
            }
            resp_rx
                .await
                .unwrap_or_else(|_| "failed to retrieve logs".to_owned())
        }
        "!stop" => {
            let (resp_tx, resp_rx) = oneshot::channel();
            if tx
                .send(MonitorCommand::Stop {
                    respond_to: resp_tx,
                })
                .await
                .is_err()
            {
                return "monitor actor is not running".to_owned();
            }
            resp_rx
                .await
                .unwrap_or_else(|_| "failed to stop process".to_owned())
        }
        "!restart" => {
            let (resp_tx, resp_rx) = oneshot::channel();
            if tx
                .send(MonitorCommand::Restart {
                    respond_to: resp_tx,
                })
                .await
                .is_err()
            {
                return "monitor actor is not running".to_owned();
            }
            resp_rx
                .await
                .unwrap_or_else(|_| "failed to restart process".to_owned())
        }
        _ => supported_commands_text(),
    }
}

fn supported_commands_text() -> String {
    [
        "supported commands:",
        "!status - report child process status and pid",
        "!logs - dump recent stdout/stderr and additional logs",
        "!stop - kill the child process and stop monitoring restarts",
        "!restart - restart child process and resume monitoring",
    ]
    .join("\n")
}

fn spawn_monitor_actor(
    client: Client,
    room_id: OwnedRoomId,
    cfg: ProcessMonitorConfig,
) -> mpsc::Sender<MonitorCommand> {
    let (cmd_tx, mut cmd_rx) = mpsc::channel::<MonitorCommand>(32);
    let (line_tx, mut line_rx) = mpsc::unbounded_channel::<LineEvent>();

    tokio::spawn(async move {
        let tail_lines = cfg.tail_lines.max(1);
        let restart_delay = Duration::from_secs(cfg.restart_delay_secs.max(1));

        let mut stdout_tail: VecDeque<String> = VecDeque::with_capacity(tail_lines);
        let mut stderr_tail: VecDeque<String> = VecDeque::with_capacity(tail_lines);

        let mut desired_running = true;
        let mut child: Option<ChildHandle> = None;
        let mut next_start_at = Some(Instant::now());

        let mut tick = tokio::time::interval(Duration::from_millis(300));

        loop {
            tokio::select! {
                Some(cmd) = cmd_rx.recv() => {
                    match cmd {
                        MonitorCommand::Status { respond_to } => {
                            let status = if let Some(ch) = child.as_ref() {
                                format!("child process is running (pid {})", ch.pid)
                            } else if desired_running {
                                "child process is not running (restart scheduled)".to_owned()
                            } else {
                                "child process is stopped".to_owned()
                            };
                            let _ = respond_to.send(status);
                        }
                        MonitorCommand::Logs { respond_to } => {
                            let report = render_logs_report(
                                &stdout_tail,
                                &stderr_tail,
                                &cfg.extra_logs,
                                tail_lines,
                            ).await;
                            let _ = respond_to.send(report);
                        }
                        MonitorCommand::Stop { respond_to } => {
                            desired_running = false;
                            next_start_at = None;

                            let reply = if let Some(mut running) = child.take() {
                                if let Err(err) = running.child.kill().await {
                                    format!("failed to kill child process {}: {err}", running.pid)
                                } else {
                                    let _ = running.child.wait().await;
                                    format!("child process {} stopped", running.pid)
                                }
                            } else {
                                "child process is already stopped".to_owned()
                            };

                            let _ = respond_to.send(reply);
                        }
                        MonitorCommand::Restart { respond_to } => {
                            desired_running = true;

                            if let Some(mut running) = child.take() {
                                let _ = running.child.kill().await;
                                let _ = running.child.wait().await;
                            }

                            let reply = match start_child_process(&cfg, line_tx.clone()).await {
                                Ok(ch) => {
                                    let pid = ch.pid;
                                    child = Some(ch);
                                    next_start_at = None;
                                    format!("child process started (pid {pid})")
                                }
                                Err(err) => {
                                    next_start_at = Some(Instant::now() + restart_delay);
                                    format!("failed to start child process: {err}")
                                }
                            };

                            let _ = respond_to.send(reply);
                        }
                    }
                }

                Some(line) = line_rx.recv() => {
                    match line.kind {
                        StreamKind::Stdout => push_tail_line(&mut stdout_tail, line.line, tail_lines),
                        StreamKind::Stderr => push_tail_line(&mut stderr_tail, line.line, tail_lines),
                    }
                }

                _ = tick.tick() => {
                    if let Some(running) = child.as_mut() {
                        match running.child.try_wait() {
                            Ok(Some(status)) => {
                                let pid = running.pid;
                                child = None;

                                if desired_running {
                                    let exit_desc = match status.code() {
                                        Some(code) => format!("exit code {code}"),
                                        None => "terminated by signal".to_owned(),
                                    };

                                    let logs = render_logs_report(
                                        &stdout_tail,
                                        &stderr_tail,
                                        &cfg.extra_logs,
                                        tail_lines,
                                    ).await;

                                    let crash_message = format!(
                                        "process `{}` crashed (pid {}, {})\n{}",
                                        cfg.program,
                                        pid,
                                        exit_desc,
                                        logs
                                    );

                                    if let Err(err) = MatrixBot::send_room_text(&client, &room_id, &crash_message).await {
                                        eprintln!("failed to send crash report: {err}");
                                    }

                                    next_start_at = Some(Instant::now() + restart_delay);
                                }
                            }
                            Ok(None) => {}
                            Err(err) => {
                                eprintln!("failed to poll child process status: {err}");
                                child = None;
                                if desired_running {
                                    next_start_at = Some(Instant::now() + restart_delay);
                                }
                            }
                        }
                    }

                    if desired_running && child.is_none() {
                        let should_start_now = next_start_at.is_none_or(|at| Instant::now() >= at);
                        if should_start_now {
                            match start_child_process(&cfg, line_tx.clone()).await {
                                Ok(ch) => {
                                    println!("child process started (pid {})", ch.pid);
                                    child = Some(ch);
                                    next_start_at = None;
                                }
                                Err(err) => {
                                    eprintln!("failed to start child process: {err}");
                                    next_start_at = Some(Instant::now() + restart_delay);
                                }
                            }
                        }
                    }
                }
            }
        }
    });

    cmd_tx
}

fn push_tail_line(buffer: &mut VecDeque<String>, line: String, max_lines: usize) {
    buffer.push_back(line);
    while buffer.len() > max_lines {
        let _ = buffer.pop_front();
    }
}

async fn start_child_process(
    cfg: &ProcessMonitorConfig,
    line_tx: mpsc::UnboundedSender<LineEvent>,
) -> Result<ChildHandle> {
    let mut cmd = Command::new(&cfg.program);
    cmd.args(&cfg.args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    if let Some(dir) = cfg.working_dir.as_ref() {
        cmd.current_dir(dir);
    }

    for (k, v) in &cfg.env {
        cmd.env(k, v);
    }

    let mut child = cmd
        .spawn()
        .with_context(|| format!("failed to spawn process `{}`", cfg.program))?;

    let pid = child
        .id()
        .ok_or_else(|| anyhow!("spawned child process has no pid"))?;

    if let Some(stdout) = child.stdout.take() {
        tokio::spawn(pipe_reader_task(
            stdout,
            StreamKind::Stdout,
            line_tx.clone(),
        ));
    }

    if let Some(stderr) = child.stderr.take() {
        tokio::spawn(pipe_reader_task(stderr, StreamKind::Stderr, line_tx));
    }

    Ok(ChildHandle { child, pid })
}

async fn pipe_reader_task<R>(reader: R, kind: StreamKind, line_tx: mpsc::UnboundedSender<LineEvent>)
where
    R: AsyncRead + Unpin + Send + 'static,
{
    let mut lines = BufReader::new(reader).lines();

    loop {
        match lines.next_line().await {
            Ok(Some(line)) => {
                let _ = line_tx.send(LineEvent {
                    kind: match kind {
                        StreamKind::Stdout => StreamKind::Stdout,
                        StreamKind::Stderr => StreamKind::Stderr,
                    },
                    line,
                });
            }
            Ok(None) => break,
            Err(err) => {
                eprintln!("failed to read child output: {err}");
                break;
            }
        }
    }
}

async fn render_logs_report(
    stdout_tail: &VecDeque<String>,
    stderr_tail: &VecDeque<String>,
    extra_logs: &[PathBuf],
    tail_lines: usize,
) -> String {
    let mut out = String::new();

    out.push_str("stdout (tail):\n");
    out.push_str(&format_lines_block(stdout_tail));

    out.push_str("\nstderr (tail):\n");
    out.push_str(&format_lines_block(stderr_tail));

    if !extra_logs.is_empty() {
        for path in extra_logs {
            out.push_str(&format!("\n{} (tail):\n", path.display()));
            out.push_str(&tail_file(path, tail_lines).await);
        }
    }

    out
}

fn format_lines_block(lines: &VecDeque<String>) -> String {
    if lines.is_empty() {
        return "<empty>\n".to_owned();
    }

    let mut text = String::new();
    for line in lines {
        text.push_str(line);
        text.push('\n');
    }
    text
}

async fn tail_file(path: &Path, tail_lines: usize) -> String {
    match tokio::fs::read_to_string(path).await {
        Ok(content) => {
            let lines: Vec<&str> = content.lines().collect();
            let start = lines.len().saturating_sub(tail_lines);
            if start == lines.len() {
                return "<empty>\n".to_owned();
            }

            let mut result = String::new();
            for line in &lines[start..] {
                result.push_str(line);
                result.push('\n');
            }
            result
        }
        Err(err) => format!("<failed to read file: {err}>\n"),
    }
}

pub async fn load_monitor_config(path: &Path) -> Result<MonitorConfig> {
    let raw = tokio::fs::read_to_string(path)
        .await
        .with_context(|| format!("failed to read config file {}", path.display()))?;

    toml::from_str(&raw).context("failed to parse TOML config")
}

pub async fn run_monitor_from_config_file(path: &Path) -> Result<()> {
    let cfg = load_monitor_config(path).await?;

    let bot_cfg = BotConfig {
        homeserver_url: cfg.matrix.homeserver_url.clone(),
        user_id: cfg.matrix.user_id.clone(),
        device_id: cfg.matrix.device_id.clone(),
        access_token: cfg.matrix.access_token.clone(),
        store_path: cfg.matrix.store_path.clone(),
        store_passphrase: cfg.matrix.store_passphrase.clone(),
    };

    let bot = MatrixBot::login_with_access_token(&bot_cfg)
        .await
        .context("matrix authentication failed")?;

    bot.run_monitor_bot(cfg).await
}
