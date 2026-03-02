use std::{
    collections::HashSet,
    path::PathBuf,
    sync::{Arc, Mutex},
};

use anyhow::{Context, Result, anyhow};
use futures_util::StreamExt;
use matrix_sdk::{
    Client, Room, SessionMeta, SessionTokens,
    authentication::matrix::MatrixSession,
    config::SyncSettings,
    encryption::{LocalTrust, verification::SasVerification},
    ruma::{
        OwnedDeviceId, OwnedRoomId, OwnedUserId,
        events::key::verification::{
            request::ToDeviceKeyVerificationRequestEvent, start::ToDeviceKeyVerificationStartEvent,
        },
        events::room::member::{MembershipState, StrippedRoomMemberEvent},
        events::room::message::{
            MessageType, OriginalSyncRoomMessageEvent, RoomMessageEventContent,
        },
    },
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

impl MatrixBot {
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

    pub async fn send_text_message(&self, room_id: &OwnedRoomId, body: &str) -> Result<()> {
        let room = self.client.get_room(room_id).ok_or_else(|| {
            anyhow!("room {room_id} is not known by this client, sync first or join it")
        })?;

        room.send(RoomMessageEventContent::text_plain(body))
            .await
            .context("failed to send message")?;

        Ok(())
    }

    pub async fn verify_all_devices_for_user(&self, user_id: &OwnedUserId) -> Result<usize> {
        let devices = self
            .client
            .encryption()
            .get_user_devices(user_id)
            .await
            .context("failed to fetch user devices")?;

        let mut verified = 0usize;
        for device in devices.devices() {
            device
                .set_local_trust(LocalTrust::Verified)
                .await
                .with_context(|| format!("failed to verify device {}", device.device_id()))?;
            verified += 1;
        }

        Ok(verified)
    }

    pub async fn run_sync_loop(&self) -> Result<()> {
        let active_sas_flows: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));

        self.client.add_event_handler({
            let active_sas_flows = active_sas_flows.clone();
            move |event: ToDeviceKeyVerificationRequestEvent, client: Client| {
                let active_sas_flows = active_sas_flows.clone();
                async move {
                    let flow_id = event.content.transaction_id.to_string();
                    let sender = event.sender;
                    MatrixBot::handle_verification_request_flow(
                        client,
                        sender,
                        flow_id,
                        active_sas_flows,
                    )
                    .await;
                }
            }
        });

        self.client.add_event_handler(
            {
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
            },
        );

        let own_user_id = self.client.user_id().map(|id| id.to_owned());
        self.client
            .add_event_handler(move |event: StrippedRoomMemberEvent, room: Room| {
                let own_user_id = own_user_id.clone();
                async move {
                    let Some(own_user_id) = own_user_id else {
                        return;
                    };

                    if event.state_key != own_user_id {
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
            move |event: OriginalSyncRoomMessageEvent, room: Room, client: Client| {
                let active_sas_flows = active_sas_flows.clone();
                async move {
                    if let MessageType::VerificationRequest(_) = &event.content.msgtype {
                        // In-room verification uses the request event_id as flow_id.
                        MatrixBot::handle_verification_request_flow(
                            client,
                            event.sender.clone(),
                            event.event_id.to_string(),
                            active_sas_flows,
                        )
                        .await;
                        return;
                    }

                    let room_id = room.room_id();
                    if let MessageType::Text(text) = &event.content.msgtype {
                        println!("[{room_id}] {}: {}", event.sender, text.body);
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

    pub fn client(&self) -> &Client {
        &self.client
    }
}
