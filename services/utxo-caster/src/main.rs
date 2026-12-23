use anyhow::{anyhow, Context, Result};
use async_nats::jetstream::{self, consumer::pull::Config as ConsumerConfig, message::AckKind};
use bigdecimal::BigDecimal;
use chrono::{DateTime, Utc};
use futures::StreamExt;
use rustody_core::{
    default_dust_limit_for_chain, utxo_script_type_for_chain, UtxoScriptType, UtxoSignInput,
    UtxoTxRequestPayload, VaultClient, VaultError,
};
use rustody_db::{
    fetch_available_utxos_for_update, finalize_utxo_broadcast, init_db_pool, lock_utxos,
    mark_egress_failed, spawn_balance_worker, unlock_utxos_for_tx, BalanceUpdate,
};
use std::collections::HashMap;
use std::env;
use std::str::FromStr;
use std::time::Duration;
use tracing::{error, info, warn};
use uuid::Uuid;

mod coin_selector;
use coin_selector::{
    create_selector, CoinSelectionError, CoinSelectionStrategy, SelectionRequest, UtxoCandidate,
};

mod fee_rate;
use fee_rate::create_fee_rate_provider;

mod rpc;
use rpc::{RpcError, UtxoCasterRpcClient};

mod tx_builder;
use tx_builder::build_unsigned_tx;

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
        eprintln!("Usage: utxo-caster <chain_id>");
        std::process::exit(1);
    });

    let script_type = utxo_script_type_for_chain(&chain_id)
        .ok_or_else(|| anyhow!("Unsupported UTXO chain_id: {chain_id}"))?;

    let env_prefix = chain_id.to_uppercase().replace('-', "_");
    let rpc_env_key = format!("{env_prefix}_RPC_URL");
    let rpc_url = env::var(&rpc_env_key).with_context(|| format!("{rpc_env_key} must be set"))?;
    let nats_url = env::var("NATS_URL").context("NATS_URL must be set")?;
    let db_url = env::var("DATABASE_URL").context("DATABASE_URL must be set")?;

    let strategy_key = format!("{env_prefix}_COIN_SELECTION_STRATEGY");
    let strategy_str = env::var(&strategy_key).unwrap_or_else(|_| "oldest_first".to_string());
    let strategy = CoinSelectionStrategy::from_str(&strategy_str).map_err(|e| anyhow!(e))?;
    let selector = create_selector(strategy);

    let default_dust = default_dust_limit_for_chain(&chain_id).unwrap_or(546);
    let dust_key = format!("{env_prefix}_DUST_LIMIT");
    let dust_limit = match env::var(&dust_key) {
        Ok(val) => val
            .trim()
            .parse::<u64>()
            .with_context(|| format!("Invalid u64 value for {dust_key}: {val}"))?,
        Err(_) => default_dust,
    };

    let pool = init_db_pool(&db_url)
        .await
        .context("Failed to init DB pool")?;
    info!("Database pool initialized");

    let balance_tx = spawn_balance_worker(pool.clone(), 256);

    let rpc_client =
        UtxoCasterRpcClient::new(&rpc_url, &chain_id).context("Failed to initialize RPC client")?;
    let fee_rate_provider = create_fee_rate_provider(&chain_id, rpc_client.clone())?;
    let vault = VaultClient::from_env();

    info!(
        chain_id = %chain_id,
        ?script_type,
        ?strategy,
        dust_limit,
        "Configured utxo-caster"
    );

    let nats_client = async_nats::connect(&nats_url).await?;
    let jetstream = jetstream::new(nats_client);

    let stream_name = format!("UTXO_TX_REQUEST_{env_prefix}");
    let topic = format!("utxo.tx.request.{chain_id}");

    let stream = jetstream
        .get_or_create_stream(async_nats::jetstream::stream::Config {
            name: stream_name.clone(),
            subjects: vec![topic.clone()],
            max_age: Duration::from_secs(86400),
            ..Default::default()
        })
        .await
        .context("Failed to get or create stream for utxo-caster")?;

    let durable_name = format!("utxo_caster_{env_prefix}");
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
        "Waiting for UTXO egress transaction requests"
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

        let req: UtxoTxRequestPayload = match serde_json::from_slice(&msg.payload) {
            Ok(p) => p,
            Err(e) => {
                error!(error = %e, "Invalid payload received, acking to discard");
                let _ = msg.ack().await;
                continue;
            }
        };

        info!(
            tx_id = %req.id,
            tenant_id = %req.tenant_id,
            chain_id = %req.chain_id,
            to = %req.to_address,
            amount = req.amount,
            "Processing UTXO egress transaction request"
        );

        let fee_rate = match fee_rate_provider.get_fee_rate_sat_per_vb().await {
            Ok(rate) => rate,
            Err(e) => {
                error!(tx_id = %req.id, error = %e, "Failed to resolve fee rate, nacking for retry");
                let _ = msg.ack_with(AckKind::Nak(None)).await;
                continue;
            }
        };

        let mut db_tx = match pool.begin().await {
            Ok(tx) => tx,
            Err(e) => {
                error!(tx_id = %req.id, error = %e, "Failed to start DB transaction, nacking");
                let _ = msg.ack_with(AckKind::Nak(None)).await;
                continue;
            }
        };

        let available_rows = match fetch_available_utxos_for_update(
            &mut db_tx,
            req.tenant_id,
            &req.chain_id,
        )
        .await
        {
            Ok(rows) => rows,
            Err(e) => {
                let _ = db_tx.rollback().await;
                error!(tx_id = %req.id, error = %e, "Failed to query available UTXOs, nacking");
                let _ = msg.ack_with(AckKind::Nak(None)).await;
                continue;
            }
        };

        let candidates: Vec<UtxoCandidate> = match available_rows
            .into_iter()
            .map(|r| {
                let amount = r
                    .amount
                    .to_string()
                    .parse::<u64>()
                    .with_context(|| format!("Invalid UTXO amount: {}", r.amount))?;
                Ok(UtxoCandidate {
                    id: r.id,
                    tx_hash: r.tx_hash,
                    vout: u32::try_from(r.vout)
                        .with_context(|| format!("Invalid negative vout: {}", r.vout))?,
                    amount,
                    script_pubkey: r.script_pubkey,
                    address_id: r.address_id,
                    derivation_path: r.derivation_path,
                    block_number: r.block_number,
                    created_at: DateTime::<Utc>::from_naive_utc_and_offset(r.created_at, Utc),
                })
            })
            .collect::<Result<Vec<_>>>()
        {
            Ok(c) => c,
            Err(e) => {
                let _ = db_tx.rollback().await;
                error!(tx_id = %req.id, error = %e, "Failed to decode candidate UTXOs, marking FAILED");
                let _ = mark_egress_failed(&pool, req.id).await;
                let _ = msg.ack().await;
                continue;
            }
        };

        let selection = match selector.select(
            &candidates,
            &SelectionRequest {
                target_amount: req.amount,
                fee_rate_sat_per_vb: fee_rate,
                script_type,
                dust_limit,
            },
        ) {
            Ok(res) => res,
            Err(
                CoinSelectionError::InsufficientFunds { .. } | CoinSelectionError::NoCandidates,
            ) => {
                let _ = db_tx.rollback().await;
                warn!(tx_id = %req.id, "Insufficient available UTXOs, marking FAILED");
                let _ = mark_egress_failed(&pool, req.id).await;
                let _ = msg.ack().await;
                continue;
            }
            Err(e) => {
                let _ = db_tx.rollback().await;
                error!(tx_id = %req.id, error = %e, "Coin selection failed, marking FAILED");
                let _ = mark_egress_failed(&pool, req.id).await;
                let _ = msg.ack().await;
                continue;
            }
        };

        let selected_ids: Vec<Uuid> = selection.selected.iter().map(|u| u.id).collect();
        if let Err(e) = lock_utxos(&mut db_tx, &selected_ids, req.id).await {
            let _ = db_tx.rollback().await;
            error!(tx_id = %req.id, error = %e, "Failed to lock selected UTXOs, nacking");
            let _ = msg.ack_with(AckKind::Nak(None)).await;
            continue;
        }

        if let Err(e) = db_tx.commit().await {
            error!(tx_id = %req.id, error = %e, "Failed to commit UTXO lock transaction, nacking");
            let _ = msg.ack_with(AckKind::Nak(None)).await;
            continue;
        }

        let unsigned_tx_hex = match build_unsigned_tx(
            &req.chain_id,
            script_type,
            &selection.selected,
            &req.to_address,
            req.amount,
            selection.change_amount,
        ) {
            Ok(hex_tx) => hex_tx,
            Err(e) => {
                error!(tx_id = %req.id, error = %e, "Failed to build unsigned transaction, unlocking UTXOs and marking FAILED");
                let _ = unlock_utxos_for_tx(&pool, req.id, true).await;
                let _ = msg.ack().await;
                continue;
            }
        };

        let sign_inputs: Vec<UtxoSignInput> = selection
            .selected
            .iter()
            .map(|u| UtxoSignInput {
                derivation_path: u.derivation_path.clone(),
                amount: match script_type {
                    UtxoScriptType::SegWitV0 => Some(u.amount as i64),
                    UtxoScriptType::LegacyP2PKH => None,
                },
                script_pubkey: u.script_pubkey.clone(),
            })
            .collect();

        info!(
            tx_id = %req.id,
            inputs = selection.selected.len(),
            total_input = selection.total_input,
            fee = selection.fee,
            change = selection.change_amount,
            fee_rate,
            "Requesting Vault UTXO signature"
        );

        let signed_res = match vault
            .sign_utxo_transaction(
                &req.network_id,
                req.tenant_id,
                &unsigned_tx_hex,
                &sign_inputs,
            )
            .await
        {
            Ok(res) => res,
            Err(VaultError::Http(e)) => {
                error!(tx_id = %req.id, error = %e, "Vault unreachable, unlocking UTXOs and nacking");
                let _ = unlock_utxos_for_tx(&pool, req.id, false).await;
                let _ = msg.ack_with(AckKind::Nak(None)).await;
                continue;
            }
            Err(VaultError::Api { status, message }) if status.is_server_error() => {
                error!(tx_id = %req.id, %status, message, "Vault server error, unlocking UTXOs and nacking");
                let _ = unlock_utxos_for_tx(&pool, req.id, false).await;
                let _ = msg.ack_with(AckKind::Nak(None)).await;
                continue;
            }
            Err(e) => {
                error!(tx_id = %req.id, error = %e, "Vault rejected signing request, unlocking UTXOs and marking FAILED");
                let _ = unlock_utxos_for_tx(&pool, req.id, true).await;
                let _ = msg.ack().await;
                continue;
            }
        };

        let txid = match rpc_client.send_raw_transaction(&signed_res.signed_tx).await {
            Ok(hash) => hash,
            Err(RpcError::Transient(e)) => {
                error!(tx_id = %req.id, error = %e, "Transient RPC broadcast error, unlocking UTXOs and nacking");
                let _ = unlock_utxos_for_tx(&pool, req.id, false).await;
                let _ = msg.ack_with(AckKind::Nak(None)).await;
                continue;
            }
            Err(RpcError::Rejected { code, message }) => {
                error!(tx_id = %req.id, code, message, "Node RPC rejected signed transaction, unlocking UTXOs and marking FAILED");
                let _ = unlock_utxos_for_tx(&pool, req.id, true).await;
                let _ = msg.ack().await;
                continue;
            }
        };

        let change_output = if selection.change_amount > 0 {
            Some((
                1u32,
                selection.change_amount,
                selection.selected[0].script_pubkey.as_str(),
            ))
        } else {
            None
        };

        if let Err(e) = finalize_utxo_broadcast(
            &pool,
            req.id,
            &req.chain_id,
            &txid,
            selection.selected[0].address_id,
            selection.fee,
            change_output,
        )
        .await
        {
            error!(
                tx_id = %req.id,
                txid = %txid,
                error = %e,
                "Broadcast succeeded but DB finalization failed; nacking for manual inspection"
            );
            let _ = msg.ack_with(AckKind::Nak(None)).await;
            continue;
        }

        let mut spent_by_addr_map: HashMap<Uuid, u64> = HashMap::new();
        for u in &selection.selected {
            *spent_by_addr_map.entry(u.address_id).or_insert(0) += u.amount;
        }
        for (address_id, amt) in spent_by_addr_map {
            let delta = -BigDecimal::from(amt);
            if let Err(e) = balance_tx
                .send(BalanceUpdate {
                    address_id,
                    chain_id: req.chain_id.clone(),
                    asset_id: req.asset_id.clone(),
                    delta,
                })
                .await
            {
                error!(
                    tx_id = %req.id,
                    address_id = %address_id,
                    error = %e,
                    "Failed to enqueue balance debit update"
                );
            }
        }

        info!(
            tx_id = %req.id,
            txid = %txid,
            chain_id = %req.chain_id,
            "UTXO egress transaction signed, broadcast, and finalized"
        );

        if let Err(e) = msg.ack().await {
            error!(tx_id = %req.id, error = %e, "Failed to ack NATS message");
        }
    }

    Ok(())
}
