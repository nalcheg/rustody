mod assets;
mod processor;

use alloy::network::AnyNetwork;
use alloy::providers::ProviderBuilder;
use anyhow::{Context, Result};
use assets::{start_asset_listener, AssetMap};
use async_nats::jetstream::{
    self,
    consumer::{pull::Config as ConsumerConfig, Consumer},
};
use dotenvy::dotenv;
use futures::StreamExt;
use processor::BlockProcessor;
use rustody_db::{get_tracked_addresses_map_by_network, init_db_pool};
use rustody_telemetry::{global, init_telemetry, BlockPipelineMetrics, TelemetryConfig};
use std::env;
use std::sync::Arc;
use std::time::Duration;
use tracing::{error, info};

#[tokio::main]
async fn main() -> Result<()> {
    dotenv().ok();

    let cfg = Config::from_env()?;
    let telemetry = init_telemetry(TelemetryConfig {
        service_name: "evm-tx-parser".to_string(),
        chain_id: cfg.chain_id.clone(),
    })?;
    let metrics = BlockPipelineMetrics::new(&global::meter("evm-tx-parser"));

    let pool = init_db_pool(&cfg.db_url)
        .await
        .context("Failed to init DB pool")?;
    info!("Database pool initialized");

    let tracked_assets: AssetMap = Arc::new(dashmap::DashMap::new());
    start_asset_listener(pool.clone(), cfg.chain_id.clone(), tracked_assets.clone()).await?;

    info!(url = %cfg.rpc_url, "Connecting to EVM RPC");
    let provider = ProviderBuilder::new()
        .network::<AnyNetwork>()
        .connect(&cfg.rpc_url)
        .await?;

    let consumer = setup_nats_consumer(&cfg).await?;

    let native_asset_id: String = sqlx::query_scalar(
        "SELECT id FROM assets WHERE chain_id = $1 AND contract_address IS NULL AND deleted_at IS NULL",
    )
    .bind(&cfg.chain_id)
    .fetch_one(&pool)
    .await
    .with_context(|| format!("Failed to find native asset for chain_id '{}'", cfg.chain_id))?;
    info!(chain_id = %cfg.chain_id, native_asset_id = %native_asset_id, "Resolved native asset");

    let tracked_addresses = get_tracked_addresses_map_by_network(&pool, "evm").await?;
    info!(
        count = tracked_addresses.len(),
        network_id = "evm",
        "Loaded tracked addresses for EVM"
    );

    let mut processor = BlockProcessor::new(
        cfg.chain_id,
        native_asset_id,
        pool,
        provider,
        metrics,
        tracked_assets,
        tracked_addresses,
    );

    let mut messages = consumer
        .stream()
        .max_messages_per_batch(1)
        .messages()
        .await?;
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);

    info!("Waiting for block messages from NATS");
    loop {
        tokio::select! {
            _ = &mut shutdown => {
                info!("Shutdown signal received, flushing telemetry");
                break;
            }
            maybe_msg = messages.next() => {
                let Some(msg_result) = maybe_msg else {
                    break;
                };

                match msg_result {
                    Ok(msg) => processor.process_message(msg).await,
                    Err(e) => error!(error = %e, "Error receiving message from consumer"),
                }
            }
        }
    }

    telemetry.shutdown();
    Ok(())
}

struct Config {
    chain_id: String,
    env_prefix: String,
    rpc_url: String,
    nats_url: String,
    db_url: String,
}

impl Config {
    fn from_env() -> Result<Self> {
        let chain_id = env::args().nth(1).unwrap_or_else(|| {
            eprintln!("Usage: evm-tx-parser <chain_id>");
            std::process::exit(1);
        });

        let env_prefix = chain_id.to_uppercase().replace('-', "_");
        let rpc_env_key = format!("{}_RPC", env_prefix);
        let rpc_url = env::var(&rpc_env_key).with_context(|| format!("{rpc_env_key} must be set"))?;
        let nats_url = env::var("NATS_URL").context("NATS_URL must be set")?;
        let db_url = env::var("DATABASE_URL").context("DATABASE_URL must be set")?;

        Ok(Self {
            chain_id,
            env_prefix,
            rpc_url,
            nats_url,
            db_url,
        })
    }
}

async fn setup_nats_consumer(cfg: &Config) -> Result<Consumer<ConsumerConfig>> {
    info!("Connecting to NATS");
    let nats_client = async_nats::connect(&cfg.nats_url).await?;
    let jetstream = jetstream::new(nats_client);

    let stream_name = format!("EVM_BLOCKS_{}", cfg.env_prefix);
    let filter_subject = format!("evm.blocks.{}", cfg.chain_id);
    let stream = jetstream
        .get_or_create_stream(async_nats::jetstream::stream::Config {
            name: stream_name.clone(),
            subjects: vec![
                format!("schedules.evm.blocks.{}.*", cfg.chain_id),
                filter_subject.clone(),
            ],
            max_age: Duration::from_secs(3600),
            allow_message_schedules: true,
            ..Default::default()
        })
        .await
        .context("Failed to get or create stream")?;

    let durable_name = format!("evm_tx_parser_worker_{}", cfg.env_prefix);
    info!(stream = %stream_name, durable = %durable_name, filter_subject, "Creating Pull Consumer");
    let consumer = stream
        .get_or_create_consumer(
            &durable_name,
            ConsumerConfig {
                durable_name: Some(durable_name.clone()),
                filter_subject,
                ack_wait: Duration::from_secs(60),
                max_deliver: 10,
                ..Default::default()
            },
        )
        .await?;

    Ok(consumer)
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}
