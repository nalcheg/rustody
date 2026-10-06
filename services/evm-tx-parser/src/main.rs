use anyhow::{Context, Result};
use async_nats::jetstream::{self, consumer::pull::Config as ConsumerConfig};
use dotenvy::dotenv;
use futures::StreamExt;
use rustody_core::EvmBlockPayload;
use rustody_db::{get_tracked_addresses_by_network, init_db_pool, run_fixtures, run_migrations};
use std::env;
use std::time::{Duration, Instant};
use tracing::{error, info};

const ADDRESS_CACHE_TTL: Duration = Duration::from_secs(5);

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .json()
        .flatten_event(true)
        .with_current_span(false)
        .with_span_list(false)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    dotenv().ok();

    let nats_url = env::var("NATS_URL").context("NATS_URL must be set")?;
    let db_url = env::var("DATABASE_URL").context("DATABASE_URL must be set")?;

    let pool = init_db_pool(&db_url).await.context("Failed to init DB pool")?;
    info!("Database pool initialized");

    info!("Running database migrations");
    run_migrations(&pool).await.context("Failed to run DB migrations")?;

    if env::var("RUN_FIXTURES").unwrap_or_default() == "true" {
        info!("Running database fixtures");
        run_fixtures(&pool).await.context("Failed to run DB fixtures")?;
    }

    info!("Connecting to NATS");
    let nats_client = async_nats::connect(&nats_url).await?;
    let jetstream = jetstream::new(nats_client);

    let stream_name = "EVM_BLOCKS";
    let stream = jetstream.get_stream(stream_name).await.context("Failed to get stream")?;

    let durable_name = "evm_tx_parser_worker";
    let filter_subject = "evm.blocks.*";
    info!(stream = %stream_name, durable = durable_name, filter_subject, "Creating Pull Consumer");
    let consumer = stream
        .create_consumer(ConsumerConfig {
            durable_name: Some(durable_name.to_string()),
            filter_subject: filter_subject.to_string(),
            ..Default::default()
        })
        .await?;

    let mut tracked_addresses = get_tracked_addresses_by_network(&pool, "evm").await?;
    let mut last_address_refresh = Instant::now();
    info!(
        count = tracked_addresses.len(),
        network_id = "evm",
        "Loaded tracked addresses for EVM"
    );

    let mut messages = consumer.messages().await?;

    info!("Waiting for block messages from NATS");
    while let Some(msg_result) = messages.next().await {
        match msg_result {
            Ok(msg) => {
                match serde_json::from_slice::<EvmBlockPayload>(&msg.payload) {
                    Ok(payload) => {
                        let block_number = payload.block_number;
                        let tx_count = payload.transactions.len();
                        info!(block_number, tx_count, "Processing block");

                        if last_address_refresh.elapsed() >= ADDRESS_CACHE_TTL {
                            match get_tracked_addresses_by_network(&pool, "evm").await {
                                Ok(updated) => {
                                    tracked_addresses = updated;
                                    last_address_refresh = Instant::now();
                                }
                                Err(e) => {
                                    error!(error = %e, "Failed to refresh tracked addresses from DB");
                                }
                            }
                        }

                        for tx in payload.transactions {
                            let from_lower = tx.from.to_lowercase();
                            if tracked_addresses.contains(&from_lower) {
                                info!(
                                    block_number,
                                    tx_hash = %tx.hash,
                                    from = %tx.from,
                                    value = %tx.value,
                                    direction = "from",
                                    "Found outgoing tx from tracked address"
                                );
                            }

                            if let Some(to) = &tx.to {
                                let to_lower = to.to_lowercase();
                                if tracked_addresses.contains(&to_lower) {
                                    info!(
                                        block_number,
                                        tx_hash = %tx.hash,
                                        to = %to,
                                        value = %tx.value,
                                        direction = "to",
                                        "Found incoming tx on tracked address"
                                    );
                                }
                            }
                        }

                        if let Err(e) = msg.ack().await {
                            error!(block_number, error = %e, "Failed to ack message");
                        } else {
                            info!(block_number, tx_count, "Block processed and acked");
                        }
                    }
                    Err(e) => {
                        error!(error = %e, "Failed to deserialize payload, acking invalid message to discard");
                        let _ = msg.ack().await;
                    }
                }
            }
            Err(e) => {
                error!(error = %e, "Error receiving message from consumer");
            }
        }
    }

    Ok(())
}
