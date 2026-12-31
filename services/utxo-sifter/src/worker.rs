use crate::cache::start_address_cache;
use crate::processor::UtxoBlockProcessor;
use crate::rpc::UtxoRpcClient;
use anyhow::{Context, Result};
use async_nats::jetstream::{self, consumer::pull::Config as ConsumerConfig};
use futures::StreamExt;
use rustody_db::{init_db_pool, spawn_balance_worker};
use rustody_telemetry::{shutdown_signal, BlockPipelineMetrics};
use std::env;
use std::time::Duration;
use tracing::{error, info};

fn read_u64_env(primary: &str, fallback: &str, default: u64) -> Result<u64> {
    if let Ok(val) = env::var(primary) {
        return val
            .trim()
            .parse::<u64>()
            .with_context(|| format!("Invalid u64 value for {primary}: {val}"));
    }
    if let Ok(val) = env::var(fallback) {
        return val
            .trim()
            .parse::<u64>()
            .with_context(|| format!("Invalid u64 value for {fallback}: {val}"));
    }
    Ok(default)
}

pub async fn run(chain_id: String, metrics: BlockPipelineMetrics) -> Result<()> {
    let env_prefix = chain_id.to_uppercase().replace('-', "_");
    let rpc_env_key = format!("{}_RPC_URL", env_prefix);
    let rpc_url = env::var(&rpc_env_key).with_context(|| format!("{rpc_env_key} must be set"))?;
    let nats_url = env::var("NATS_URL").context("NATS_URL must be set")?;
    let db_url = env::var("DATABASE_URL").context("DATABASE_URL must be set")?;

    let min_confirmations = read_u64_env(
        &format!("{env_prefix}_MIN_CONFIRMATIONS"),
        "UTXO_MIN_CONFIRMATIONS",
        6,
    )?;
    let reorg_drop_blocks = read_u64_env(
        &format!("{env_prefix}_REORG_DROP_BLOCKS"),
        "UTXO_REORG_DROP_BLOCKS",
        (min_confirmations * 2).max(12),
    )?;

    info!(
        chain_id = %chain_id,
        min_confirmations,
        reorg_drop_blocks,
        "Loaded UTXO confirmation configuration"
    );

    info!("Initializing database pool");
    let pool = init_db_pool(&db_url)
        .await
        .context("Failed to init DB pool")?;

    let balance_tx = spawn_balance_worker(pool.clone(), 256);

    let network_id: String = sqlx::query_scalar("SELECT network_id FROM chains WHERE id = $1")
        .bind(&chain_id)
        .fetch_optional(&pool)
        .await?
        .unwrap_or_else(|| chain_id.clone());

    let native_asset_row: Option<(String, i32)> = sqlx::query_as(
        r#"
        SELECT id, decimals FROM assets 
        WHERE chain_id = $1 AND contract_address IS NULL AND deleted_at IS NULL
        LIMIT 1
        "#,
    )
    .bind(&chain_id)
    .fetch_optional(&pool)
    .await?;

    let (native_asset_id, decimals) = native_asset_row.unwrap_or_else(|| (chain_id.clone(), 8));

    info!(
        chain_id = %chain_id,
        network_id = %network_id,
        native_asset_id = %native_asset_id,
        decimals,
        "Network and native asset resolved"
    );

    let address_cache = start_address_cache(pool.clone(), network_id)
        .await
        .context("Failed to start in-memory address cache")?;

    info!(url = %rpc_url, "Initializing UTXO RPC client");
    let rpc_client =
        UtxoRpcClient::new(&rpc_url, &chain_id).context("Failed to initialize RPC client")?;

    info!("Connecting to NATS JetStream");
    let nats_client = async_nats::connect(&nats_url).await?;
    let jetstream = jetstream::new(nats_client);

    let stream_name = format!("UTXO_BLOCKS_{}", env_prefix);
    let filter_subject = format!("utxo.blocks.{}", chain_id);

    let stream = jetstream
        .get_or_create_stream(async_nats::jetstream::stream::Config {
            name: stream_name.clone(),
            subjects: vec![filter_subject.clone()],
            max_age: Duration::from_secs(3600),
            ..Default::default()
        })
        .await
        .context("Failed to get or create UTXO blocks stream")?;

    let durable_name = format!("utxo_sifter_worker_{}", env_prefix);
    info!(
        stream = %stream_name,
        durable = %durable_name,
        subject = %filter_subject,
        "Setting up NATS pull consumer"
    );

    let consumer = stream
        .get_or_create_consumer(
            &durable_name,
            ConsumerConfig {
                durable_name: Some(durable_name.clone()),
                filter_subject: filter_subject.clone(),
                ..Default::default()
            },
        )
        .await?;

    let processor = UtxoBlockProcessor::new(
        chain_id,
        native_asset_id,
        decimals as u32,
        min_confirmations,
        reorg_drop_blocks,
        pool,
        rpc_client,
        balance_tx,
        address_cache,
        metrics,
    );

    let mut messages = consumer.messages().await?;
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);

    info!("Waiting for UTXO block events from NATS");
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
                    Err(e) => error!(error = %e, "Error receiving message from NATS pull consumer"),
                }
            }
        }
    }

    Ok(())
}
