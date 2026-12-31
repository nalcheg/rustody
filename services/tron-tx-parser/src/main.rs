use anyhow::Result;
use dotenvy::dotenv;
use rustody_telemetry::{global, init_telemetry, BlockPipelineMetrics, TelemetryConfig};
use std::env;

mod cache;
mod finalizer;
mod processor;
mod worker;

#[tokio::main]
async fn main() -> Result<()> {
    dotenv().ok();

    let chain_id = env::args().nth(1).unwrap_or_else(|| {
        eprintln!("Usage: tron-tx-parser <chain_id>");
        std::process::exit(1);
    });

    let telemetry = init_telemetry(TelemetryConfig {
        service_name: "tron-tx-parser".to_string(),
        chain_id: chain_id.clone(),
    })?;

    let metrics = BlockPipelineMetrics::new(&global::meter("tron-tx-parser"));
    let result = worker::run(chain_id, metrics).await;

    telemetry.shutdown();
    result
}
