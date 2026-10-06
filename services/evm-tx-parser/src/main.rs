use anyhow::{Context, Result};
use async_nats::jetstream::{self, consumer::pull::Config as ConsumerConfig};
use dotenvy::dotenv;
use futures::StreamExt;
use rustody_core::EvmBlockPayload;
use rustody_db::{init_db_pool, is_address_tracked, run_migrations, run_fixtures};
use std::env;
use tracing::{error, info};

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
    let consumer = stream.create_consumer(ConsumerConfig {
        durable_name: Some(durable_name.to_string()),
        filter_subject: filter_subject.to_string(),
        ..Default::default()
    }).await?;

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
                        
                        let mut all_ok = true;
                        for tx in payload.transactions {
                            match is_address_tracked(&pool, &tx.from).await {
                                Ok(true) => {
                                    info!(
                                        block_number,
                                        tx_hash = %tx.hash,
                                        from = %tx.from,
                                        value = %tx.value,
                                        direction = "from",
                                        "Found incoming tx on tracked address"
                                    );
                                },
                                Ok(false) => {},
                                Err(e) => {
                                    error!(block_number, tx_hash = %tx.hash, address = %tx.from, error = %e, "DB error checking address");
                                    all_ok = false;
                                }
                            }
                            
                            if let Some(to) = &tx.to {
                                match is_address_tracked(&pool, to).await {
                                    Ok(true) => {
                                        info!(
                                            block_number,
                                            tx_hash = %tx.hash,
                                            to = %to,
                                            value = %tx.value,
                                            direction = "to",
                                            "Found incoming tx on tracked address"
                                        );
                                    },
                                    Ok(false) => {},
                                    Err(e) => {
                                        error!(block_number, tx_hash = %tx.hash, address = %to, error = %e, "DB error checking address");
                                        all_ok = false;
                                    }
                                }
                            }
                        }
                        
                        if all_ok {
                            if let Err(e) = msg.ack().await {
                                error!(block_number, error = %e, "Failed to ack message");
                            } else {
                                info!(block_number, tx_count, "Block processed and acked");
                            }
                        } else {
                            error!(block_number, "Failed to process all DB checks for block, not acking");
                        }
                    },
                    Err(e) => {
                        error!(error = %e, "Failed to deserialize payload, acking invalid message to discard");
                        let _ = msg.ack().await;
                    }
                }
            },
            Err(e) => {
                error!(error = %e, "Error receiving message from consumer");
            }
        }
    }

    Ok(())
}
