use std::path::PathBuf;

use anyhow::Result;
use clap::Parser;
use matrix_bot::run_monitor_from_config_file;

#[derive(Debug, Parser)]
#[command(name = "matrix-bot")]
#[command(about = "Matrix process monitor bot")]
struct Cli {
    #[arg(long, env = "MATRIX_MONITOR_CONFIG", default_value = "./monitor.toml")]
    config: PathBuf,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();

    let cli = Cli::parse();
    run_monitor_from_config_file(&cli.config).await
}
