use crate::cache::{start_address_cache, start_asset_cache};
use crate::processor::TronBlockProcessor;
use anyhow::{Context, Result};
use async_nats::jetstream::{self, consumer::pull::Config as ConsumerConfig};
use futures::StreamExt;
use rustody_chains::tron::TronGridClient;
use rustody_db::{init_db_pool, spawn_balance_worker};
use rustody_telemetry::{shutdown_signal, BlockPipelineMetrics};
use std::env;
use std::time::Duration;
use tracing::{error, info};

pub async fn run(chain_id: String, metrics: BlockPipelineMetrics) -> Result<()> {
    let env_prefix = chain_id.to_uppercase().replace('-', "_");
    let nats_url = env::var("NATS_URL").context("NATS_URL must be set")?;
    let db_url = env::var("DATABASE_URL").context("DATABASE_URL must be set")?;

    let pool = init_db_pool(&db_url)
        .await
        .context("Failed to init DB pool")?;

    let native_asset_id: String = sqlx::query_scalar(
        "SELECT id FROM assets WHERE chain_id = $1 AND contract_address IS NULL AND deleted_at IS NULL",
    )
    .bind(&chain_id)
    .fetch_optional(&pool)
    .await?
    .unwrap_or_else(|| "trx".to_string());

    let balance_tx = spawn_balance_worker(pool.clone(), 256);
    let address_cache = start_address_cache(pool.clone())
        .await
        .context("Failed to start TRON address cache")?;
    let asset_cache = start_asset_cache(pool.clone(), chain_id.clone())
        .await
        .context("Failed to start TRC-20 asset cache")?;

    let tron_client =
        TronGridClient::from_env(&chain_id).context("Failed to initialize TronGrid client")?;

    info!("Connecting to NATS JetStream");
    let nats_client = async_nats::connect(&nats_url).await?;
    let jetstream = jetstream::new(nats_client);

    let stream_name = format!("TRON_BLOCKS_{env_prefix}");
    let filter_subject = format!("tron.blocks.{chain_id}");

    let stream = jetstream
        .get_or_create_stream(async_nats::jetstream::stream::Config {
            name: stream_name.clone(),
            subjects: vec![filter_subject.clone()],
            max_age: Duration::from_secs(3600),
            ..Default::default()
        })
        .await
        .context("Failed to get or create TRON blocks stream")?;

    let durable_name = format!("tron_tx_parser_{env_prefix}");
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

    let processor = TronBlockProcessor::new(
        chain_id,
        native_asset_id,
        pool,
        tron_client,
        balance_tx,
        address_cache,
        asset_cache,
        metrics,
    );

    let mut messages = consumer.messages().await?;
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);

    info!(
        stream = %stream_name,
        durable = %durable_name,
        subject = %filter_subject,
        "Waiting for TRON block events from NATS"
    );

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
                    Err(e) => error!(error = %e, "Error receiving message from TRON pull consumer"),
                }
            }
        }
    }

    Ok(())
}
