use anyhow::Result;
use dotenvy::dotenv;
use rustody_telemetry::{global, init_telemetry, BlockPipelineMetrics, TelemetryConfig};
use std::env;

mod cache;
mod finalizer;
mod processor;
mod rpc;
mod worker;

#[tokio::main]
async fn main() -> Result<()> {
    dotenv().ok();

    let chain_id = env::args().nth(1).unwrap_or_else(|| {
        eprintln!("Usage: utxo-sifter <chain_id>");
        std::process::exit(1);
    });

    let telemetry = init_telemetry(TelemetryConfig {
        service_name: "utxo-sifter".to_string(),
        chain_id: chain_id.clone(),
    })?;

    let metrics = BlockPipelineMetrics::new(&global::meter("utxo-sifter"));
    let result = worker::run(chain_id, metrics).await;

    telemetry.shutdown();
    result
}
