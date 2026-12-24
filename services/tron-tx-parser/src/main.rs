use anyhow::{Context, Result};
use async_nats::jetstream::{self, consumer::pull::Config as ConsumerConfig, message::AckKind};
use bigdecimal::BigDecimal;
use dotenvy::dotenv;
use futures::StreamExt;
use rustody_chains::tron::{
    parse_u256_hex_to_decimal, tron_hex20_to_base58, tron_hex41_to_base58, TronGridClient,
};
use rustody_core::TronBlockPayload;
use rustody_db::{
    get_pending_ingress_for_finalization, init_db_pool, insert_ingress_transaction, run_fixtures,
    run_migrations, spawn_balance_worker, transition_pending_ingress_status, BalanceUpdate,
    IngressTransaction,
};
use sqlx::PgPool;
use std::env;
use std::time::Duration;
use tokio::sync::mpsc;
use tracing::{error, info, warn};
use uuid::Uuid;

mod cache;
use cache::{start_address_cache, start_asset_cache, AddressCache, AssetMap};

const TRC20_TRANSFER_TOPIC: &str =
    "ddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef";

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
        eprintln!("Usage: tron-tx-parser <chain_id>");
        std::process::exit(1);
    });

    let env_prefix = chain_id.to_uppercase().replace('-', "_");
    let nats_url = env::var("NATS_URL").context("NATS_URL must be set")?;
    let db_url = env::var("DATABASE_URL").context("DATABASE_URL must be set")?;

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

    let mut messages = consumer.messages().await?;
    info!(
        stream = %stream_name,
        durable = %durable_name,
        subject = %filter_subject,
        "Waiting for TRON block events from NATS"
    );

    while let Some(msg_result) = messages.next().await {
        match msg_result {
            Ok(msg) => {
                let payload: TronBlockPayload = match serde_json::from_slice(&msg.payload) {
                    Ok(p) => p,
                    Err(e) => {
                        error!(error = %e, "Invalid TRON block payload, discarding");
                        let _ = msg.ack().await;
                        continue;
                    }
                };

                let block_number = payload.block_number;
                if let Err(e) = process_block(
                    &pool,
                    &tron_client,
                    &chain_id,
                    &native_asset_id,
                    block_number,
                    &address_cache,
                    &asset_cache,
                )
                .await
                {
                    error!(block_number, error = %e, "Failed to process TRON block, nacking");
                    let _ = msg.ack_with(AckKind::Nak(None)).await;
                    continue;
                }

                finalize_pending_tron_txs(&pool, &tron_client, &balance_tx, &chain_id).await;

                if let Err(e) = msg.ack().await {
                    error!(block_number, error = %e, "Failed to ack TRON block message");
                } else {
                    info!(block_number, "TRON block processed and acked");
                }
            }
            Err(e) => {
                error!(error = %e, "Error receiving message from TRON pull consumer");
            }
        }
    }

    Ok(())
}

async fn process_block(
    pool: &PgPool,
    tron_client: &TronGridClient,
    chain_id: &str,
    native_asset_id: &str,
    block_number: u64,
    address_cache: &AddressCache,
    asset_cache: &AssetMap,
) -> Result<()> {
    let block = tron_client
        .get_block_by_num(block_number)
        .await
        .with_context(|| format!("getblockbynum({block_number}) failed"))?;

    let tx_infos = tron_client
        .get_transaction_info_by_block_num(block_number)
        .await
        .with_context(|| format!("gettransactioninfobyblocknum({block_number}) failed"))?;

    let now = chrono::Utc::now().naive_utc();

    for tx in block.transactions {
        let succeeded = tx
            .ret
            .first()
            .and_then(|r| r.contract_ret.as_deref())
            .is_some_and(|s| s == "SUCCESS");
        if !succeeded {
            continue;
        }

        let Some(contract) = tx.raw_data.contract.first() else {
            continue;
        };
        if contract.contract_type != "TransferContract" {
            continue;
        }

        let Some(to_hex) = contract
            .parameter
            .value
            .get("to_address")
            .and_then(|v| v.as_str())
        else {
            continue;
        };
        let Some(amount_val) = contract
            .parameter
            .value
            .get("amount")
            .and_then(|v| v.as_i64())
        else {
            continue;
        };
        if amount_val <= 0 {
            continue;
        }

        let to_base58 = match tron_hex41_to_base58(to_hex) {
            Ok(addr) => addr,
            Err(e) => {
                warn!(tx_hash = %tx.tx_id, to_hex, error = %e, "Failed to convert TRON to_address");
                continue;
            }
        };

        if let Some(entry) = address_cache.get(&to_base58) {
            let address_id = *entry.value();
            let ingress_tx = IngressTransaction {
                id: Uuid::new_v4(),
                chain_id: chain_id.to_string(),
                address_id,
                tx_hash: tx.tx_id.clone(),
                output_index: 0,
                amount: BigDecimal::from(amount_val),
                asset_id: native_asset_id.to_string(),
                block_number: Some(block_number as i64),
                status: "PENDING".to_string(),
                created_at: now,
            };

            insert_ingress_transaction(pool, ingress_tx)
                .await
                .with_context(|| format!("Failed to insert native TRX tx {}", tx.tx_id))?;

            info!(
                tx_hash = %tx.tx_id,
                to = %to_base58,
                amount = amount_val,
                block_number,
                "Recorded pending native TRX ingress transaction"
            );
        }
    }

    for info in tx_infos {
        if let Some(receipt) = &info.receipt {
            if let Some(result) = receipt.result.as_deref() {
                if result != "SUCCESS" {
                    continue;
                }
            }
        }

        for (log_index, log) in info.log.iter().enumerate() {
            if log.topics.len() < 3 {
                continue;
            }

            let topic0 = log.topics[0]
                .trim_start_matches("0x")
                .trim_start_matches("0X");
            if !topic0.eq_ignore_ascii_case(TRC20_TRANSFER_TOPIC) {
                continue;
            }

            let contract_base58 = match tron_hex20_to_base58(&log.address) {
                Ok(addr) => addr,
                Err(_) => continue,
            };

            let Some(asset_entry) = asset_cache.get(&contract_base58) else {
                continue;
            };
            let asset_id = asset_entry.id.clone();

            let topic2 = log.topics[2]
                .trim_start_matches("0x")
                .trim_start_matches("0X");
            if topic2.len() < 40 {
                continue;
            }
            let recipient_hex20 = &topic2[topic2.len() - 40..];
            let recipient_base58 = match tron_hex20_to_base58(recipient_hex20) {
                Ok(addr) => addr,
                Err(_) => continue,
            };

            let Some(addr_entry) = address_cache.get(&recipient_base58) else {
                continue;
            };
            let address_id = *addr_entry.value();

            let amount = match parse_u256_hex_to_decimal(&log.data) {
                Ok(val) if val > BigDecimal::from(0) => val,
                Ok(_) => continue,
                Err(e) => {
                    warn!(tx_hash = %info.id, log_index, error = %e, "Failed to parse TRC-20 Transfer data");
                    continue;
                }
            };

            let ingress_tx = IngressTransaction {
                id: Uuid::new_v4(),
                chain_id: chain_id.to_string(),
                address_id,
                tx_hash: info.id.clone(),
                output_index: log_index as i32,
                amount: amount.clone(),
                asset_id: asset_id.clone(),
                block_number: Some(block_number as i64),
                status: "PENDING".to_string(),
                created_at: now,
            };

            insert_ingress_transaction(pool, ingress_tx)
                .await
                .with_context(|| {
                    format!(
                        "Failed to insert TRC-20 transfer {} log {}",
                        info.id, log_index
                    )
                })?;

            info!(
                tx_hash = %info.id,
                log_index,
                asset_id = %asset_id,
                to = %recipient_base58,
                amount = %amount,
                block_number,
                "Recorded pending TRC-20 ingress transaction"
            );
        }
    }

    Ok(())
}

async fn finalize_pending_tron_txs(
    pool: &PgPool,
    tron_client: &TronGridClient,
    balance_tx: &mpsc::Sender<BalanceUpdate>,
    chain_id: &str,
) {
    let solidified_number = match tron_client.get_solidity_now_block().await {
        Ok(block) => block.block_header.raw_data.number,
        Err(e) => {
            error!(chain_id, error = %e, "Failed to fetch TRON solidity tip block");
            return;
        }
    };

    let candidates = match get_pending_ingress_for_finalization(
        pool,
        chain_id,
        solidified_number as i64,
    )
    .await
    {
        Ok(rows) => rows,
        Err(e) => {
            error!(chain_id, error = %e, "Failed to query pending TRON ingress transactions");
            return;
        }
    };

    for tx in candidates {
        match tron_client
            .get_solidity_transaction_by_id(&tx.tx_hash)
            .await
        {
            Ok(Some(_)) => {
                match transition_pending_ingress_status(pool, tx.id, "CONFIRMED").await {
                    Ok(true) => {
                        if let Err(e) = balance_tx
                            .send(BalanceUpdate {
                                address_id: tx.address_id,
                                chain_id: tx.chain_id.clone(),
                                asset_id: tx.asset_id.clone(),
                                delta: tx.amount.clone(),
                            })
                            .await
                        {
                            error!(tx_id = %tx.id, error = %e, "Failed to enqueue TRON balance credit");
                        }

                        info!(
                            tx_id = %tx.id,
                            tx_hash = %tx.tx_hash,
                            output_index = tx.output_index,
                            asset_id = %tx.asset_id,
                            amount = %tx.amount,
                            solidified_number,
                            "TRON ingress transaction solidified as CONFIRMED"
                        );
                    }
                    Ok(false) => {}
                    Err(e) => {
                        error!(tx_id = %tx.id, error = %e, "Failed to confirm TRON ingress transaction");
                    }
                }
            }
            Ok(None) => match transition_pending_ingress_status(pool, tx.id, "DROPPED").await {
                Ok(true) => {
                    warn!(
                        tx_id = %tx.id,
                        tx_hash = %tx.tx_hash,
                        block_number = ?tx.block_number,
                        solidified_number,
                        "TRON ingress transaction missing from solidity node; marked DROPPED"
                    );
                }
                Ok(false) => {}
                Err(e) => {
                    error!(tx_id = %tx.id, error = %e, "Failed to mark TRON ingress transaction as DROPPED");
                }
            },
            Err(e) => {
                error!(
                    tx_id = %tx.id,
                    tx_hash = %tx.tx_hash,
                    error = %e,
                    "Failed to query /walletsolidity/gettransactionbyid during finalization"
                );
            }
        }
    }
}
