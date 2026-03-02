use std::path::PathBuf;

use anyhow::{Context, Result, anyhow};
use matrix_sdk::{
    Client, Room, SessionMeta, SessionTokens,
    authentication::matrix::MatrixSession,
    config::SyncSettings,
    encryption::LocalTrust,
    ruma::{
        OwnedDeviceId, OwnedRoomId, OwnedUserId,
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
                        Err(err) => eprintln!("failed to join invited room {}: {err}", room.room_id()),
                    }
                }
            });

        self.client.add_event_handler(
            |event: OriginalSyncRoomMessageEvent, room: Room| async move {
                let room_id = room.room_id();
                if let MessageType::Text(text) = &event.content.msgtype {
                    println!("[{room_id}] {}: {}", event.sender, text.body);
                }
            },
        );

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
