use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use clap::{Parser, Subcommand};
use matrix_bot::{BotConfig, MatrixBot};
use matrix_sdk::ruma::{OwnedDeviceId, OwnedRoomId, OwnedUserId};

#[derive(Debug, Parser)]
#[command(name = "matrix-bot")]
#[command(about = "Matrix bot CLI with E2EE-capable persistent crypto store")]
struct Cli {
    #[arg(long, env = "MATRIX_HOMESERVER")]
    homeserver_url: String,

    #[arg(long, env = "MATRIX_USER_ID")]
    user_id: OwnedUserId,

    #[arg(long, env = "MATRIX_DEVICE_ID")]
    device_id: OwnedDeviceId,

    #[arg(long, env = "MATRIX_ACCESS_TOKEN")]
    access_token: String,

    #[arg(long, env = "MATRIX_STORE_PATH", default_value = "./matrix_store")]
    store_path: PathBuf,

    #[arg(long, env = "MATRIX_STORE_PASSPHRASE")]
    store_passphrase: Option<String>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    Send {
        #[arg(long)]
        room_id: OwnedRoomId,
        #[arg(long)]
        message: String,
    },
    Listen,
    VerifySessions {
        #[arg(long)]
        user_id: Option<OwnedUserId>,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();

    let cli = Cli::parse();

    let cfg = BotConfig {
        homeserver_url: cli.homeserver_url,
        user_id: cli.user_id,
        device_id: cli.device_id,
        access_token: cli.access_token,
        store_path: cli.store_path,
        store_passphrase: cli.store_passphrase,
    };

    let bot = MatrixBot::login_with_access_token(&cfg)
        .await
        .context("matrix authentication failed")?;

    match cli.command {
        Commands::Send { room_id, message } => {
            bot.send_text_message(&room_id, &message).await?;
            println!("message sent to {room_id}");
        }
        Commands::Listen => {
            println!("listening for messages (Ctrl+C to stop)...");
            bot.run_sync_loop().await?;
        }
        Commands::VerifySessions { user_id } => {
            let user_to_verify = match user_id {
                Some(id) => id,
                None => bot
                    .client()
                    .user_id()
                    .map(|id| id.to_owned())
                    .ok_or_else(|| anyhow!("missing logged-in user id"))?,
            };

            let count = bot.verify_all_devices_for_user(&user_to_verify).await?;
            println!("verified {count} devices for {user_to_verify}");
        }
    }

    // Give matrix-sdk/background sqlite tasks time to finish so runtime shutdown
    // doesn't cancel blocking pool work and emit a panic on exit.
    drop(bot);
    tokio::time::sleep(Duration::from_millis(250)).await;

    Ok(())
}
