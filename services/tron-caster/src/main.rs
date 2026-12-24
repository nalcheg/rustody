use anyhow::{anyhow, Context, Result};
use async_nats::jetstream::{self, consumer::pull::Config as ConsumerConfig, message::AckKind};
use bigdecimal::BigDecimal;
use futures::StreamExt;
use rustody_chains::tron::{
    attach_signature_and_encode_hex, build_trc20_raw, build_trx_raw, TronClientError,
    TronGridClient,
};
use rustody_core::{TronTxRequestPayload, VaultClient, VaultError};
use rustody_db::{init_db_pool, mark_egress_failed, spawn_balance_worker, BalanceUpdate};
use sqlx::PgPool;
use std::env;
use std::str::FromStr;
use std::time::Duration;
use tracing::{error, info, warn};
use uuid::Uuid;

const DEFAULT_TRC20_FEE_LIMIT_SUN: i64 = 50_000_000;

fn decimal_str_to_be_bytes(s: &str) -> Result<Vec<u8>> {
    let trimmed = s.trim();
    if trimmed.is_empty() || !trimmed.bytes().all(|b| b.is_ascii_digit()) {
        return Err(anyhow!("Invalid unsigned decimal amount: {s}"));
    }

    let mut bytes = [0u8; 32];
    for ch in trimmed.bytes() {
        let mut carry = (ch - b'0') as u16;
        for byte in bytes.iter_mut().rev() {
            let val = (*byte as u16) * 10 + carry;
            *byte = (val & 0xff) as u8;
            carry = val >> 8;
        }
        if carry != 0 {
            return Err(anyhow!("Amount overflows uint256: {s}"));
        }
    }

    let first_nonzero = bytes.iter().position(|&b| b != 0).unwrap_or(31);
    Ok(bytes[first_nonzero..].to_vec())
}

async fn mark_egress_pending(
    pool: &PgPool,
    egress_tx_id: Uuid,
    txid: &str,
) -> Result<Option<Uuid>> {
    let row: Option<(Option<Uuid>,)> = sqlx::query_as(
        r#"
        UPDATE egress_transactions
        SET status = 'PENDING'::transaction_status,
            tx_hash = $2,
            updated_at = NOW()
        WHERE id = $1
        RETURNING address_id
        "#,
    )
    .bind(egress_tx_id)
    .bind(txid)
    .fetch_optional(pool)
    .await?;

    Ok(row.and_then(|(addr_id,)| addr_id))
}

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

    dotenvy::dotenv().ok();

    let chain_id = env::args().nth(1).unwrap_or_else(|| {
        eprintln!("Usage: tron-caster <chain_id>");
        std::process::exit(1);
    });

    let env_prefix = chain_id.to_uppercase().replace('-', "_");
    let nats_url = env::var("NATS_URL").context("NATS_URL must be set")?;
    let db_url = env::var("DATABASE_URL").context("DATABASE_URL must be set")?;

    let fee_limit_key = format!("{env_prefix}_TRC20_FEE_LIMIT");
    let trc20_fee_limit = match env::var(&fee_limit_key) {
        Ok(val) => val
            .trim()
            .parse::<i64>()
            .with_context(|| format!("Invalid i64 value for {fee_limit_key}: {val}"))?,
        Err(_) => DEFAULT_TRC20_FEE_LIMIT_SUN,
    };

    let pool = init_db_pool(&db_url)
        .await
        .context("Failed to init DB pool")?;
    let balance_tx = spawn_balance_worker(pool.clone(), 256);

    let tron_client =
        TronGridClient::from_env(&chain_id).context("Failed to initialize TronGrid client")?;
    let vault = VaultClient::from_env();

    info!(chain_id = %chain_id, trc20_fee_limit, "Configured tron-caster");

    let nats_client = async_nats::connect(&nats_url).await?;
    let jetstream = jetstream::new(nats_client);

    let stream_name = format!("TRON_TX_REQUEST_{env_prefix}");
    let topic = format!("tron.tx.request.{chain_id}");

    let stream = jetstream
        .get_or_create_stream(async_nats::jetstream::stream::Config {
            name: stream_name.clone(),
            subjects: vec![topic.clone()],
            max_age: Duration::from_secs(86400),
            ..Default::default()
        })
        .await
        .context("Failed to get or create stream for tron-caster")?;

    let durable_name = format!("tron_caster_{env_prefix}");
    let consumer = stream
        .get_or_create_consumer(
            &durable_name,
            ConsumerConfig {
                durable_name: Some(durable_name.clone()),
                filter_subject: topic.clone(),
                ..Default::default()
            },
        )
        .await
        .context("Failed to get or create consumer")?;

    info!(
        stream = %stream_name,
        durable = %durable_name,
        topic = %topic,
        "Waiting for TRON egress transaction requests"
    );

    let mut messages = consumer.messages().await?;

    while let Some(msg_result) = messages.next().await {
        let msg = match msg_result {
            Ok(m) => m,
            Err(e) => {
                error!(error = %e, "Error reading message from consumer");
                continue;
            }
        };

        let req: TronTxRequestPayload = match serde_json::from_slice(&msg.payload) {
            Ok(p) => p,
            Err(e) => {
                error!(error = %e, "Invalid payload received, acking to discard");
                let _ = msg.ack().await;
                continue;
            }
        };

        info!(
            tx_id = %req.id,
            chain_id = %req.chain_id,
            asset_id = %req.asset_id,
            from = %req.from_address,
            to = %req.to_address,
            amount = %req.amount,
            contract = ?req.contract_address,
            "Processing TRON egress transaction request"
        );

        let now_block = match tron_client.get_now_block().await {
            Ok(b) => b,
            Err(e) => {
                error!(tx_id = %req.id, error = %e, "Failed to fetch latest block for TaPoS, nacking");
                let _ = msg.ack_with(AckKind::Nak(None)).await;
                continue;
            }
        };

        let ref_block_num = now_block.block_header.raw_data.number;
        let timestamp_ms = chrono::Utc::now().timestamp_millis();

        let built_res = match &req.contract_address {
            None => match req.amount.trim().parse::<i64>() {
                Ok(amount_sun) if amount_sun > 0 => build_trx_raw(
                    &req.from_address,
                    &req.to_address,
                    amount_sun,
                    ref_block_num,
                    &now_block.block_id,
                    timestamp_ms,
                )
                .map_err(|e| anyhow!(e)),
                _ => Err(anyhow!("Invalid TRX amount: {}", req.amount)),
            },
            Some(contract_addr) => decimal_str_to_be_bytes(&req.amount).and_then(|amount_be| {
                build_trc20_raw(
                    &req.from_address,
                    contract_addr,
                    &req.to_address,
                    &amount_be,
                    trc20_fee_limit,
                    ref_block_num,
                    &now_block.block_id,
                    timestamp_ms,
                )
                .map_err(|e| anyhow!(e))
            }),
        };

        let built = match built_res {
            Ok(b) => b,
            Err(e) => {
                error!(tx_id = %req.id, error = %e, "Failed to build TRON transaction locally, marking FAILED");
                let _ = mark_egress_failed(&pool, req.id).await;
                let _ = msg.ack().await;
                continue;
            }
        };

        let signed = match vault
            .sign_tron_transaction(
                &req.network_id,
                req.tenant_id,
                &req.derivation_path,
                &built.txid,
            )
            .await
        {
            Ok(s) => s,
            Err(VaultError::Http(e)) => {
                error!(tx_id = %req.id, error = %e, "Vault unreachable, nacking");
                let _ = msg.ack_with(AckKind::Nak(None)).await;
                continue;
            }
            Err(VaultError::Api { status, message }) if status.is_server_error() => {
                error!(tx_id = %req.id, %status, message, "Vault server error, nacking");
                let _ = msg.ack_with(AckKind::Nak(None)).await;
                continue;
            }
            Err(e) => {
                error!(tx_id = %req.id, error = %e, "Vault rejected TRON signing request, marking FAILED");
                let _ = mark_egress_failed(&pool, req.id).await;
                let _ = msg.ack().await;
                continue;
            }
        };

        let signed_tx_hex = match attach_signature_and_encode_hex(built.raw, &signed.signature) {
            Ok(h) => h,
            Err(e) => {
                error!(tx_id = %req.id, error = %e, "Failed to assemble signed TRON protobuf, marking FAILED");
                let _ = mark_egress_failed(&pool, req.id).await;
                let _ = msg.ack().await;
                continue;
            }
        };

        match tron_client.broadcast_hex(&signed_tx_hex).await {
            Ok(res) if res.result => {
                let txid = res.txid.unwrap_or(built.txid);
                match mark_egress_pending(&pool, req.id, &txid).await {
                    Ok(Some(address_id)) => {
                        if let Ok(amount_dec) = BigDecimal::from_str(&req.amount) {
                            if let Err(e) = balance_tx
                                .send(BalanceUpdate {
                                    address_id,
                                    chain_id: req.chain_id.clone(),
                                    asset_id: req.asset_id.clone(),
                                    delta: -amount_dec,
                                })
                                .await
                            {
                                error!(tx_id = %req.id, error = %e, "Failed to enqueue TRON balance debit");
                            }
                        }
                    }
                    Ok(None) => {}
                    Err(e) => {
                        error!(
                            tx_id = %req.id,
                            txid = %txid,
                            error = %e,
                            "TRON broadcast succeeded but DB update failed; nacking"
                        );
                        let _ = msg.ack_with(AckKind::Nak(None)).await;
                        continue;
                    }
                }

                info!(
                    tx_id = %req.id,
                    txid = %txid,
                    chain_id = %req.chain_id,
                    "TRON egress transaction signed, broadcast, and marked PENDING"
                );
                if let Err(e) = msg.ack().await {
                    error!(tx_id = %req.id, error = %e, "Failed to ack NATS message");
                }
            }
            Ok(res) => {
                warn!(
                    tx_id = %req.id,
                    code = ?res.code,
                    message = ?res.decoded_message(),
                    "TronGrid rejected broadcasthex; marking FAILED"
                );
                let _ = mark_egress_failed(&pool, req.id).await;
                let _ = msg.ack().await;
            }
            Err(TronClientError::Http(e)) => {
                error!(tx_id = %req.id, error = %e, "Transient TronGrid broadcast error, nacking");
                let _ = msg.ack_with(AckKind::Nak(None)).await;
            }
            Err(TronClientError::Api { status, body }) if status == 429 || status >= 500 => {
                error!(tx_id = %req.id, status, body, "TronGrid rate-limit/5xx error, nacking");
                let _ = msg.ack_with(AckKind::Nak(None)).await;
            }
            Err(e) => {
                error!(tx_id = %req.id, error = %e, "Permanent TronGrid broadcast error, marking FAILED");
                let _ = mark_egress_failed(&pool, req.id).await;
                let _ = msg.ack().await;
            }
        }
    }

    Ok(())
}
