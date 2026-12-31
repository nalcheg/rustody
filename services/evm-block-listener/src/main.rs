use anyhow::Result;
use dotenvy::dotenv;
use rustody_telemetry::{global, init_telemetry, BlockPipelineMetrics, TelemetryConfig};
use std::env;

mod listener;

#[tokio::main]
async fn main() -> Result<()> {
    dotenv().ok();

    let chain_id = env::args().nth(1).unwrap_or_else(|| {
        eprintln!("Usage: evm-block-listener <chain_id>");
        std::process::exit(1);
    });

    let telemetry = init_telemetry(TelemetryConfig {
        service_name: "evm-block-listener".to_string(),
        chain_id: chain_id.clone(),
    })?;

    let metrics = BlockPipelineMetrics::new(&global::meter("evm-block-listener"));
    let result = listener::run(chain_id, metrics).await;

    telemetry.shutdown();
    result
}
