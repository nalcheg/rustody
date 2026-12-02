use alloy::consensus::TxEip1559;
use alloy::primitives::{Address, Bytes, TxKind, U256};
use alloy::providers::{Provider, ProviderBuilder};
use alloy::rpc::types::{BlockNumberOrTag, TransactionRequest};
use alloy::sol;
use alloy::sol_types::SolCall;
use alloy_consensus::transaction::RlpEcdsaEncodableTx;
use anyhow::{Context, Result};
use async_nats::jetstream::{self, consumer::pull::Config as ConsumerConfig, message::AckKind};
use dotenvy::dotenv;
use futures::StreamExt;
use rustody_core::{EvmTxRequestPayload, VaultClient};
use rustody_db::init_db_pool;
use std::env;
use std::str::FromStr;
use tracing::{error, info, warn};

sol! {
    function transfer(address to, uint256 amount) external returns (bool);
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

    dotenv().ok();

    let chain_id_arg = env::args().nth(1).unwrap_or_else(|| {
        eprintln!("Usage: evm-caster <chain_id>");
        std::process::exit(1);
    });

    let env_prefix = chain_id_arg.to_uppercase().replace('-', "_");
    let rpc_env_key = format!("{}_RPC", env_prefix);
    let rpc_url = env::var(&rpc_env_key).with_context(|| format!("{rpc_env_key} must be set"))?;
    let nats_url = env::var("NATS_URL").context("NATS_URL must be set")?;
    let db_url = env::var("DATABASE_URL").context("DATABASE_URL must be set")?;

    let pool = init_db_pool(&db_url)
        .await
        .context("Failed to init DB pool")?;
    info!("Database pool initialized");

    let vault = VaultClient::from_env();

    info!(url = %rpc_url, "Connecting to EVM RPC");
    let provider = ProviderBuilder::new().connect(&rpc_url).await?;

    let chain_id_u64: u64 = provider
        .get_chain_id()
        .await
        .context("Failed to get chain_id from RPC")?;
    info!(chain_id_u64, chain_id = %chain_id_arg, "Resolved on-chain chain_id");

    info!("Connecting to NATS");
    let nats_client = async_nats::connect(&nats_url).await?;
    let jetstream = jetstream::new(nats_client);

    let stream_name = format!("EVM_TX_REQUEST_{}", env_prefix);
    let topic = format!("evm.tx.request.{}", chain_id_arg);

    let stream = jetstream
        .get_or_create_stream(async_nats::jetstream::stream::Config {
            name: stream_name.clone(),
            subjects: vec![topic.clone()],
            max_age: std::time::Duration::from_secs(86400),
            ..Default::default()
        })
        .await
        .context("Failed to get or create stream for evm-caster")?;

    let durable_name = format!("evm_caster_{}", env_prefix);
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
        "Waiting for EVM egress transaction requests"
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

        let req: EvmTxRequestPayload = match serde_json::from_slice(&msg.payload) {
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
            from = %req.from_address,
            to = %req.to_address,
            amount = %req.amount,
            contract = ?req.asset_contract_address,
            "Processing egress transaction request"
        );

        let from_addr = match Address::from_str(&req.from_address) {
            Ok(a) => a,
            Err(e) => {
                error!(tx_id = %req.id, error = %e, "Invalid from_address, discarding");
                let _ = msg.ack().await;
                continue;
            }
        };

        let to_addr = match Address::from_str(&req.to_address) {
            Ok(a) => a,
            Err(e) => {
                error!(tx_id = %req.id, error = %e, "Invalid to_address, discarding");
                let _ = msg.ack().await;
                continue;
            }
        };

        let amount_u256 = match U256::from_str(&req.amount) {
            Ok(v) => v,
            Err(e) => {
                error!(tx_id = %req.id, error = %e, "Invalid amount U256, discarding");
                let _ = msg.ack().await;
                continue;
            }
        };

        let nonce = match provider
            .get_transaction_count(from_addr)
            .block_id(BlockNumberOrTag::Pending.into())
            .await
        {
            Ok(n) => n,
            Err(e) => {
                error!(tx_id = %req.id, error = %e, "RPC error fetching nonce, nacking for retry");
                let _ = msg.ack_with(AckKind::Nak(None)).await;
                continue;
            }
        };

        let (max_fee_per_gas, max_priority_fee_per_gas) = match provider
            .estimate_eip1559_fees()
            .await
        {
            Ok(fees) => {
                let priority_fee = fees.max_priority_fee_per_gas.max(1_500_000_000);
                let base_estimate = fees.max_fee_per_gas.max(priority_fee + 2_000_000_000);
                let buffer = base_estimate / 10;
                (base_estimate + buffer, priority_fee)
            }
            Err(e) => {
                warn!(tx_id = %req.id, error = %e, "estimate_eip1559_fees failed, attempting gas_price fallback");
                match provider.get_gas_price().await {
                    Ok(gas_price) => {
                        let priority = 1_500_000_000u128;
                        let max_fee = (gas_price * 12 / 10).max(priority);
                        (max_fee, priority)
                    }
                    Err(rpc_err) => {
                        error!(tx_id = %req.id, error = %rpc_err, "Failed to fetch fee estimates from RPC, nacking for retry");
                        let _ = msg.ack_with(AckKind::Nak(None)).await;
                        continue;
                    }
                }
            }
        };

        // TODO / NOTE: For legacy EVM networks without EIP-1559 support (e.g. BSC, older chains),
        // assemble Type 0 (Legacy) transaction using gas_price instead of max_fee / max_priority_fee.
        let (to_kind, tx_value, tx_data, gas_limit) = match &req.asset_contract_address {
            None => {
                let to_kind = TxKind::Call(to_addr);
                let tx_value = amount_u256;
                let tx_data = Bytes::default();
                let gas_limit = 21_000u64;
                (to_kind, tx_value, tx_data, gas_limit)
            }
            Some(contract_str) => {
                let contract_addr = match Address::from_str(contract_str) {
                    Ok(a) => a,
                    Err(e) => {
                        error!(tx_id = %req.id, error = %e, "Invalid contract address, discarding");
                        let _ = msg.ack().await;
                        continue;
                    }
                };

                let call_data = transferCall {
                    to: to_addr,
                    amount: amount_u256,
                }
                .abi_encode();

                let to_kind = TxKind::Call(contract_addr);
                let tx_value = U256::ZERO;
                let tx_data = Bytes::from(call_data);

                let estimate_req = TransactionRequest {
                    from: Some(from_addr),
                    to: Some(to_kind),
                    value: Some(tx_value),
                    input: alloy::rpc::types::TransactionInput::new(tx_data.clone()),
                    ..Default::default()
                };

                let estimated_gas = match provider.estimate_gas(estimate_req).await {
                    Ok(g) => (g * 12) / 10 + 10_000,
                    Err(e) => {
                        error!(tx_id = %req.id, error = %e, "Failed to estimate gas for ERC20 transfer, nacking for retry");
                        let _ = msg.ack_with(AckKind::Nak(None)).await;
                        continue;
                    }
                };

                (to_kind, tx_value, tx_data, estimated_gas)
            }
        };

        let unsigned_tx = TxEip1559 {
            chain_id: chain_id_u64,
            nonce,
            gas_limit,
            max_fee_per_gas,
            max_priority_fee_per_gas,
            to: to_kind,
            value: tx_value,
            input: tx_data,
            access_list: Default::default(),
        };

        let mut unsigned_tx_bytes = Vec::new();
        unsigned_tx_bytes.push(0x02);
        let payload_len = unsigned_tx.rlp_encoded_fields_length() + 3;
        alloy::rlp::Header {
            list: true,
            payload_length: payload_len,
        }
        .encode(&mut unsigned_tx_bytes);
        unsigned_tx.rlp_encode_fields(&mut unsigned_tx_bytes);
        unsigned_tx_bytes.push(0x80);
        unsigned_tx_bytes.push(0x80);
        unsigned_tx_bytes.push(0x80);
        let unsigned_tx_hex = format!("0x{}", hex::encode(&unsigned_tx_bytes));

        info!(
            tx_id = %req.id,
            nonce,
            gas_limit,
            max_fee_per_gas,
            max_priority_fee_per_gas,
            "Requesting Vault signature"
        );

        let signed_res = match vault
            .sign_evm_transaction(
                &req.network_id,
                req.tenant_id,
                &req.derivation_path,
                &unsigned_tx_hex,
            )
            .await
        {
            Ok(s) => s,
            Err(e) => {
                error!(tx_id = %req.id, error = %e, "Vault signing failed or unavailable, nacking for retry");
                let _ = msg.ack_with(AckKind::Nak(None)).await;
                continue;
            }
        };

        let signed_bytes: Vec<u8> = match hex::decode(signed_res.signed_tx.trim_start_matches("0x"))
        {
            Ok(b) => b,
            Err(e) => {
                error!(tx_id = %req.id, error = %e, "Failed to decode signed transaction hex from Vault");
                let _ = msg.ack_with(AckKind::Nak(None)).await;
                continue;
            }
        };

        info!(tx_id = %req.id, "Broadcasting signed transaction to RPC");
        let pending_tx = match provider.send_raw_transaction(&signed_bytes).await {
            Ok(p) => p,
            Err(e) => {
                error!(tx_id = %req.id, error = %e, "RPC failed to broadcast transaction, nacking for retry");
                let _ = msg.ack_with(AckKind::Nak(None)).await;
                continue;
            }
        };

        let tx_hash = format!("{:?}", pending_tx.tx_hash());
        info!(tx_id = %req.id, tx_hash = %tx_hash, "Transaction successfully broadcasted");

        let update_result = sqlx::query!(
            r#"
            UPDATE egress_transactions
            SET status = 'PENDING'::transaction_status,
                tx_hash = $1
            WHERE id = $2
            "#,
            tx_hash,
            req.id
        )
        .execute(&pool)
        .await;

        match update_result {
            Ok(_) => {
                info!(tx_id = %req.id, tx_hash = %tx_hash, "Updated egress_transactions status to PENDING");
                if let Err(e) = msg.ack().await {
                    error!(tx_id = %req.id, error = %e, "Failed to ack NATS message after successful update");
                }
            }
            Err(e) => {
                error!(tx_id = %req.id, error = %e, "Failed to update egress_transactions in DB");
                let _ = msg.ack_with(AckKind::Nak(None)).await;
            }
        }
    }

    Ok(())
}
