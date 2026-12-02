use anyhow::{Context, Result};
use async_nats::jetstream::{self, consumer::pull::Config as ConsumerConfig, message::AckKind};
use bigdecimal::BigDecimal;
use dotenvy::dotenv;
use futures::StreamExt;
use rust_decimal::Decimal;
use rustody_core::UtxoBlockPayload;
use rustody_db::{
    init_db_pool, insert_ingress_transaction, run_fixtures, run_migrations, IngressTransaction,
};
use sqlx::PgPool;
use std::collections::HashMap;
use std::env;
use std::str::FromStr;
use std::time::Duration;
use tracing::{error, info};
use uuid::Uuid;

mod cache;
use cache::{start_address_cache, AddressCache};

mod rpc;
use rpc::{ParsedBlock, UtxoRpcClient};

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

    let chain_id = env::args().nth(1).unwrap_or_else(|| {
        eprintln!("Usage: utxo-sifter <chain_id>");
        std::process::exit(1);
    });

    let env_prefix = chain_id.to_uppercase().replace('-', "_");
    let rpc_env_key = format!("{}_RPC_URL", env_prefix);
    let rpc_url = env::var(&rpc_env_key).with_context(|| format!("{rpc_env_key} must be set"))?;
    let nats_url = env::var("NATS_URL").context("NATS_URL must be set")?;
    let db_url = env::var("DATABASE_URL").context("DATABASE_URL must be set")?;

    info!("Initializing database pool");
    let pool = init_db_pool(&db_url)
        .await
        .context("Failed to init DB pool")?;

    info!("Running database migrations");
    run_migrations(&pool)
        .await
        .context("Failed to run DB migrations")?;

    if env::var("RUN_FIXTURES").unwrap_or_default() == "true" {
        info!("Running database fixtures");
        run_fixtures(&pool)
            .await
            .context("Failed to run DB fixtures")?;
    }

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

    let address_cache = start_address_cache(pool.clone(), network_id.clone())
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

    let mut messages = consumer.messages().await?;
    info!("Waiting for UTXO block events from NATS");

    while let Some(msg_result) = messages.next().await {
        match msg_result {
            Ok(msg) => {
                let payload: UtxoBlockPayload = match serde_json::from_slice(&msg.payload) {
                    Ok(p) => p,
                    Err(e) => {
                        error!(error = %e, "Invalid block payload, discarding");
                        let _ = msg.ack().await;
                        continue;
                    }
                };

                let block_hash = payload.block_hash;
                info!(block_hash = %block_hash, chain_id = %chain_id, "Processing block");

                let parsed_block = match rpc_client.fetch_block(&block_hash).await {
                    Ok(b) => b,
                    Err(e) => {
                        error!(block_hash = %block_hash, error = %e, "RPC block fetch failed, nacking message");
                        let _ = msg.ack_with(AckKind::Nak(None)).await;
                        continue;
                    }
                };

                if let Err(e) = process_block(
                    &pool,
                    &chain_id,
                    &native_asset_id,
                    decimals as u32,
                    &address_cache,
                    parsed_block,
                )
                .await
                {
                    error!(block_hash = %block_hash, error = %e, "Database processing failed, nacking message");
                    let _ = msg.ack_with(AckKind::Nak(None)).await;
                    continue;
                }

                if let Err(e) = msg.ack().await {
                    error!(block_hash = %block_hash, error = %e, "Failed to ack message");
                } else {
                    info!(block_hash = %block_hash, "Block successfully processed and acked");
                }
            }
            Err(e) => {
                error!(error = %e, "Error receiving message from NATS pull consumer");
            }
        }
    }

    Ok(())
}

async fn process_block(
    pool: &PgPool,
    chain_id: &str,
    native_asset_id: &str,
    decimals: u32,
    address_cache: &AddressCache,
    block: ParsedBlock,
) -> Result<()> {
    let tx_count = block.transactions.len();
    let block_height = block.height;
    let block_hash = block.hash;

    info!(
        block_hash = %block_hash,
        block_height,
        tx_count,
        "Scanning transactions for tracked address outputs"
    );

    let multiplier = Decimal::from(10u64.pow(decimals));

    for tx in block.transactions {
        let mut deposits: HashMap<Uuid, BigDecimal> = HashMap::new();

        for vout in tx.vout {
            if vout.value <= Decimal::ZERO {
                continue;
            }

            for addr in vout.addresses {
                let matched_id = address_cache
                    .get(&addr)
                    .map(|entry| *entry.value())
                    .or_else(|| {
                        if addr.starts_with("bc1") || addr.starts_with("tb1") {
                            address_cache
                                .get(&addr.to_lowercase())
                                .map(|entry| *entry.value())
                        } else {
                            None
                        }
                    });

                if let Some(address_id) = matched_id {
                    let base_units = (vout.value * multiplier).trunc();
                    let amount_dec = BigDecimal::from_str(&base_units.to_string())?;
                    let current = deposits
                        .entry(address_id)
                        .or_insert_with(|| BigDecimal::from(0));
                    *current += amount_dec;
                }
            }
        }

        for (address_id, total_amount) in deposits {
            info!(
                tx_hash = %tx.txid,
                address_id = %address_id,
                amount = %total_amount,
                "Identified tracked deposit"
            );

            let ingress_tx = IngressTransaction {
                id: Uuid::new_v4(),
                chain_id: chain_id.to_string(),
                address_id,
                tx_hash: tx.txid.clone(),
                amount: total_amount,
                asset_id: native_asset_id.to_string(),
                block_number: block_height,
                status: "PENDING".to_string(),
                created_at: chrono::Utc::now().naive_utc(),
            };

            insert_ingress_transaction(pool, ingress_tx)
                .await
                .context("Failed to insert ingress transaction")?;
        }
    }

    Ok(())
}
