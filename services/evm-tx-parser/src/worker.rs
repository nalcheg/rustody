use alloy::network::AnyNetwork;
use alloy::providers::ProviderBuilder;
use anyhow::{Context, Result};
use async_nats::jetstream::{self, consumer::pull::Config as ConsumerConfig};
use futures::StreamExt;
use rustody_db::{get_tracked_addresses_map_by_network, init_db_pool};
use rustody_telemetry::{shutdown_signal, BlockPipelineMetrics};
use std::env;
use std::sync::Arc;
use std::time::Duration;
use tracing::{error, info};

use crate::assets::{start_asset_listener, AssetMap};
use crate::processor::BlockProcessor;

pub async fn run(chain_id: String, metrics: BlockPipelineMetrics) -> Result<()> {
    let env_prefix = chain_id.to_uppercase().replace('-', "_");
    let rpc_env_key = format!("{}_RPC", env_prefix);
    let rpc_url = env::var(&rpc_env_key).with_context(|| format!("{rpc_env_key} must be set"))?;
    let nats_url = env::var("NATS_URL").context("NATS_URL must be set")?;
    let db_url = env::var("DATABASE_URL").context("DATABASE_URL must be set")?;

    let pool = init_db_pool(&db_url)
        .await
        .context("Failed to init DB pool")?;
    info!("Database pool initialized");

    let tracked_assets: AssetMap = Arc::new(dashmap::DashMap::new());
    start_asset_listener(pool.clone(), chain_id.clone(), tracked_assets.clone()).await?;

    info!(url = %rpc_url, "Connecting to EVM RPC");
    let provider = ProviderBuilder::new()
        .network::<AnyNetwork>()
        .connect(&rpc_url)
        .await?;

    info!("Connecting to NATS");
    let nats_client = async_nats::connect(&nats_url).await?;
    let jetstream = jetstream::new(nats_client);

    let stream_name = format!("EVM_BLOCKS_{}", env_prefix);
    let filter_subject = format!("evm.blocks.{}", chain_id);
    let stream = jetstream
        .get_or_create_stream(async_nats::jetstream::stream::Config {
            name: stream_name.to_string(),
            subjects: vec![
                format!("schedules.evm.blocks.{}.*", chain_id),
                filter_subject.clone(),
            ],
            max_age: Duration::from_secs(3600),
            allow_message_schedules: true,
            ..Default::default()
        })
        .await
        .context("Failed to get or create stream")?;

    let durable_name = format!("evm_tx_parser_worker_{}", env_prefix);
    info!(stream = %stream_name, durable = %durable_name, filter_subject, "Creating Pull Consumer");
    let consumer = stream
        .get_or_create_consumer(
            &durable_name,
            ConsumerConfig {
                durable_name: Some(durable_name.clone()),
                filter_subject: filter_subject.to_string(),
                ..Default::default()
            },
        )
        .await?;

    let native_asset_id: String = sqlx::query_scalar(
        "SELECT id FROM assets WHERE chain_id = $1 AND contract_address IS NULL AND deleted_at IS NULL",
    )
    .bind(&chain_id)
    .fetch_one(&pool)
    .await
    .with_context(|| format!("Failed to find native asset for chain_id '{chain_id}'"))?;
    info!(chain_id = %chain_id, native_asset_id = %native_asset_id, "Resolved native asset");

    let tracked_addresses = get_tracked_addresses_map_by_network(&pool, "evm").await?;
    info!(
        count = tracked_addresses.len(),
        network_id = "evm",
        "Loaded tracked addresses for EVM"
    );

    let mut processor = BlockProcessor::new(
        chain_id,
        native_asset_id,
        pool,
        provider,
        metrics,
        tracked_assets,
        tracked_addresses,
    );

    let mut messages = consumer.messages().await?;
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

    Ok(())
}
