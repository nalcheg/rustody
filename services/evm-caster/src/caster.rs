use alloy::consensus::TxEip1559;
use alloy::primitives::{Address, Bytes, TxKind, U256};
use alloy::providers::Provider;
use alloy::rpc::types::{BlockNumberOrTag, TransactionInput, TransactionRequest};
use alloy::sol;
use alloy::sol_types::SolCall;
use alloy_consensus::transaction::RlpEcdsaEncodableTx;
use async_nats::jetstream::{message::AckKind, Message};
use rustody_core::{EvmTxRequestPayload, VaultClient};
use rustody_telemetry::{extract_nats_context, EgressTxMetrics, OpenTelemetrySpanExt};
use sqlx::{Pool, Postgres};
use std::str::FromStr;
use std::time::Instant;
use tracing::{error, info, info_span, warn, Instrument, Span};
use uuid::Uuid;

sol! {
    function transfer(address to, uint256 amount) external returns (bool);
}

pub struct TxCaster<P> {
    chain_id: String,
    chain_id_u64: u64,
    pool: Pool<Postgres>,
    provider: P,
    vault: VaultClient,
    metrics: EgressTxMetrics,
}

impl<P: Provider> TxCaster<P> {
    pub fn new(
        chain_id: String,
        chain_id_u64: u64,
        pool: Pool<Postgres>,
        provider: P,
        vault: VaultClient,
        metrics: EgressTxMetrics,
    ) -> Self {
        Self {
            chain_id,
            chain_id_u64,
            pool,
            provider,
            vault,
            metrics,
        }
    }

    pub async fn process_message(&self, msg: Message) {
        let total_start = Instant::now();
        let (parent_cx, published_at_ms) = extract_nats_context(msg.headers.as_ref());
        let dur_queue_ms = published_at_ms.map(|ts| {
            let wait_ms = (chrono::Utc::now().timestamp_millis() - ts).max(0) as u64;
            self.metrics
                .record_stage_duration(&self.chain_id, "queue_wait", wait_ms as f64 / 1000.0);
            wait_ms
        });

        let (nats_stream, nats_consumer, nats_seq, nats_delivery_count) = match msg.info() {
            Ok(info) => (
                info.stream,
                info.consumer,
                info.stream_sequence,
                info.delivered,
            ),
            Err(_) => ("", "", 0, 0),
        };

        let tx_span = info_span!(
            "egress_tx.process",
            chain.id = %self.chain_id,
            tx.id = tracing::field::Empty,
            tx.hash = tracing::field::Empty,
            nats.stream = %nats_stream,
            nats.consumer = %nats_consumer,
            nats.seq = nats_seq,
            nats.delivery_count = nats_delivery_count,
            outcome = tracing::field::Empty,
        );
        let _ = tx_span.set_parent(parent_cx);

        let process_span = tx_span.clone();
        async {
            match self.process_payload(&msg.payload, &process_span).await {
                Ok(stats) => {
                    self.finalize_success(
                        &msg,
                        &process_span,
                        stats,
                        nats_delivery_count,
                        dur_queue_ms,
                        total_start,
                    )
                    .await;
                }
                Err(err) => {
                    self.finalize_error(&msg, &process_span, err, nats_delivery_count, total_start)
                        .await;
                }
            }
        }
        .instrument(tx_span)
        .await;
    }

    async fn process_payload(
        &self,
        payload: &[u8],
        process_span: &Span,
    ) -> Result<TxStats, TxError> {
        let req: EvmTxRequestPayload = serde_json::from_slice(payload)
            .map_err(|e| TxError::decode("decode_payload", e.to_string(), None))?;

        let tx_id = req.id;
        process_span.record("tx.id", tx_id.to_string().as_str());

        info!(
            tx_id = %tx_id,
            chain_id = %req.chain_id,
            from = %req.from_address,
            to = %req.to_address,
            amount = %req.amount,
            contract = ?req.asset_contract_address,
            "Processing egress transaction request"
        );

        let from_addr = Address::from_str(&req.from_address)
            .map_err(|e| TxError::decode("decode_from_address", e.to_string(), Some(tx_id)))?;
        let to_addr = Address::from_str(&req.to_address)
            .map_err(|e| TxError::decode("decode_to_address", e.to_string(), Some(tx_id)))?;
        let amount_u256 = U256::from_str(&req.amount)
            .map_err(|e| TxError::decode("decode_amount", e.to_string(), Some(tx_id)))?;

        let nonce = self.fetch_nonce(tx_id, from_addr).await?;
        let (max_fee_per_gas, max_priority_fee_per_gas) = self.estimate_fees(tx_id).await?;
        let prepared = self
            .prepare_tx(
                tx_id,
                from_addr,
                to_addr,
                amount_u256,
                req.asset_contract_address.as_deref(),
            )
            .await?;

        let unsigned_tx_hex = self.encode_eip1559_unsigned_tx(
            nonce,
            prepared.gas_limit,
            max_fee_per_gas,
            max_priority_fee_per_gas,
            prepared.to_kind,
            prepared.value,
            prepared.data,
        );

        info!(
            tx_id = %tx_id,
            nonce,
            gas_limit = prepared.gas_limit,
            max_fee_per_gas,
            max_priority_fee_per_gas,
            "Requesting Vault signature"
        );

        let signed_bytes = self
            .sign_with_vault(tx_id, &req, &unsigned_tx_hex)
            .await?;

        let tx_hash = self.broadcast_tx(tx_id, &signed_bytes).await?;
        process_span.record("tx.hash", tx_hash.as_str());

        self.mark_pending_in_db(tx_id, &tx_hash).await?;

        Ok(TxStats {
            tx_id,
            tx_hash,
            nonce,
            gas_limit: prepared.gas_limit,
        })
    }

    async fn fetch_nonce(&self, tx_id: Uuid, from_addr: Address) -> Result<u64, TxError> {
        let span = info_span!("rpc.get_nonce", rpc.method = "eth_getTransactionCount");
        let start = Instant::now();
        let res = async {
            self.provider
                .get_transaction_count(from_addr)
                .block_id(BlockNumberOrTag::Pending.into())
                .await
        }
        .instrument(span)
        .await;
        self.metrics
            .record_stage_duration(&self.chain_id, "rpc_nonce", start.elapsed().as_secs_f64());

        res.map_err(|e| TxError::rpc("rpc_get_nonce", e.to_string(), tx_id))
    }

    async fn estimate_fees(&self, tx_id: Uuid) -> Result<(u128, u128), TxError> {
        let span = info_span!("rpc.estimate_fees", rpc.method = "eth_feeHistory");
        let start = Instant::now();
        let res = async {
            match self.provider.estimate_eip1559_fees().await {
                Ok(fees) => {
                    let priority_fee = fees.max_priority_fee_per_gas.max(1_500_000_000);
                    let base_estimate = fees.max_fee_per_gas.max(priority_fee + 2_000_000_000);
                    let buffer = base_estimate / 10;
                    Ok((base_estimate + buffer, priority_fee))
                }
                Err(e) => {
                    warn!(tx_id = %tx_id, error = %e, "estimate_eip1559_fees failed, attempting gas_price fallback");
                    self.provider.get_gas_price().await.map(|gas_price| {
                        let priority = 1_500_000_000u128;
                        let max_fee = (gas_price * 12 / 10).max(priority);
                        (max_fee, priority)
                    })
                }
            }
        }
        .instrument(span)
        .await;
        self.metrics
            .record_stage_duration(&self.chain_id, "rpc_fees", start.elapsed().as_secs_f64());

        res.map_err(|e| TxError::rpc("rpc_estimate_fees", e.to_string(), tx_id))
    }

    // TODO / NOTE: For legacy EVM networks without EIP-1559 support (e.g. BSC, older chains),
    // assemble Type 0 (Legacy) transaction using gas_price instead of max_fee / max_priority_fee.
    async fn prepare_tx(
        &self,
        tx_id: Uuid,
        from_addr: Address,
        to_addr: Address,
        amount_u256: U256,
        contract: Option<&str>,
    ) -> Result<PreparedTx, TxError> {
        match contract {
            None => Ok(PreparedTx {
                to_kind: TxKind::Call(to_addr),
                value: amount_u256,
                data: Bytes::default(),
                gas_limit: 21_000u64,
            }),
            Some(contract_str) => {
                let contract_addr = Address::from_str(contract_str).map_err(|e| {
                    TxError::decode("decode_contract_address", e.to_string(), Some(tx_id))
                })?;

                let call_data = transferCall {
                    to: to_addr,
                    amount: amount_u256,
                }
                .abi_encode();

                let to_kind = TxKind::Call(contract_addr);
                let data = Bytes::from(call_data);

                let estimate_req = TransactionRequest {
                    from: Some(from_addr),
                    to: Some(to_kind),
                    value: Some(U256::ZERO),
                    input: TransactionInput::new(data.clone()),
                    ..Default::default()
                };

                let span = info_span!("rpc.estimate_gas", rpc.method = "eth_estimateGas");
                let start = Instant::now();
                let res = async { self.provider.estimate_gas(estimate_req).await }
                    .instrument(span)
                    .await;
                self.metrics.record_stage_duration(
                    &self.chain_id,
                    "rpc_estimate_gas",
                    start.elapsed().as_secs_f64(),
                );

                let estimated_gas = res
                    .map(|g| (g * 12) / 10 + 10_000)
                    .map_err(|e| TxError::rpc("rpc_estimate_gas", e.to_string(), tx_id))?;

                Ok(PreparedTx {
                    to_kind,
                    value: U256::ZERO,
                    data,
                    gas_limit: estimated_gas,
                })
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn encode_eip1559_unsigned_tx(
        &self,
        nonce: u64,
        gas_limit: u64,
        max_fee_per_gas: u128,
        max_priority_fee_per_gas: u128,
        to: TxKind,
        value: U256,
        input: Bytes,
    ) -> String {
        let unsigned_tx = TxEip1559 {
            chain_id: self.chain_id_u64,
            nonce,
            gas_limit,
            max_fee_per_gas,
            max_priority_fee_per_gas,
            to,
            value,
            input,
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
        format!("0x{}", hex::encode(&unsigned_tx_bytes))
    }

    async fn sign_with_vault(
        &self,
        tx_id: Uuid,
        req: &EvmTxRequestPayload,
        unsigned_tx_hex: &str,
    ) -> Result<Vec<u8>, TxError> {
        let span = info_span!("vault.sign_tx", tx.id = %tx_id);
        let start = Instant::now();
        let res = async {
            self.vault
                .sign_evm_transaction(
                    &req.network_id,
                    req.tenant_id,
                    &req.derivation_path,
                    unsigned_tx_hex,
                )
                .await
        }
        .instrument(span)
        .await;
        self.metrics
            .record_stage_duration(&self.chain_id, "vault_sign", start.elapsed().as_secs_f64());

        let signed_res = res.map_err(|e| TxError::vault("vault_sign_tx", e.to_string(), tx_id))?;

        hex::decode(signed_res.signed_tx.trim_start_matches("0x"))
            .map_err(|e| TxError::vault("decode_signed_tx", e.to_string(), tx_id))
    }

    async fn broadcast_tx(&self, tx_id: Uuid, signed_bytes: &[u8]) -> Result<String, TxError> {
        info!(tx_id = %tx_id, "Broadcasting signed transaction to RPC");
        let span = info_span!(
            "rpc.broadcast_tx",
            rpc.method = "eth_sendRawTransaction",
            tx.hash = tracing::field::Empty,
        );
        let start = Instant::now();
        let res = async { self.provider.send_raw_transaction(signed_bytes).await }
            .instrument(span.clone())
            .await;
        self.metrics.record_stage_duration(
            &self.chain_id,
            "rpc_broadcast",
            start.elapsed().as_secs_f64(),
        );

        let pending_tx = res.map_err(|e| TxError::rpc("rpc_broadcast_tx", e.to_string(), tx_id))?;
        let tx_hash = format!("{:?}", pending_tx.tx_hash());
        span.record("tx.hash", tx_hash.as_str());
        Ok(tx_hash)
    }

    async fn mark_pending_in_db(&self, tx_id: Uuid, tx_hash: &str) -> Result<(), TxError> {
        let span = info_span!("db.update_egress_tx", tx.id = %tx_id, tx.hash = %tx_hash);
        let start = Instant::now();
        let res = async {
            sqlx::query!(
                r#"
                UPDATE egress_transactions
                SET status = 'PENDING'::transaction_status,
                    tx_hash = $1
                WHERE id = $2
                "#,
                tx_hash,
                tx_id
            )
            .execute(&self.pool)
            .await
        }
        .instrument(span)
        .await;
        self.metrics
            .record_stage_duration(&self.chain_id, "db_update", start.elapsed().as_secs_f64());

        res.map(|_| ())
            .map_err(|e| TxError::db("db_update_egress_tx", e.to_string(), tx_id, Some(tx_hash)))
    }

    async fn finalize_success(
        &self,
        msg: &Message,
        process_span: &Span,
        stats: TxStats,
        delivery_count: i64,
        dur_queue_ms: Option<u64>,
        total_start: Instant,
    ) {
        let ack_result = ack_message(msg).await;
        let dur_total = total_start.elapsed();
        self.metrics
            .record_stage_duration(&self.chain_id, "total", dur_total.as_secs_f64());

        if let Err(e) = ack_result {
            process_span.record("outcome", "error");
            self.metrics
                .record_processed(&self.chain_id, "error", "other");
            error!(
                event = "egress_tx_failed",
                chain_id = %self.chain_id,
                tx_id = %stats.tx_id,
                tx_hash = %stats.tx_hash,
                delivery_count,
                error_stage = "nats_ack",
                error_type = "other",
                error_msg = %e,
                dur_total_ms = dur_total.as_millis() as u64,
                action = "ack",
            );
            return;
        }

        process_span.record("outcome", "ok");
        self.metrics.record_processed(&self.chain_id, "ok", "none");
        info!(
            event = "egress_tx_broadcasted",
            chain_id = %self.chain_id,
            tx_id = %stats.tx_id,
            tx_hash = %stats.tx_hash,
            nonce = stats.nonce,
            gas_limit = stats.gas_limit,
            delivery_count,
            dur_queue_ms = dur_queue_ms.unwrap_or(0),
            dur_total_ms = dur_total.as_millis() as u64,
            status = "ok",
        );
    }

    async fn finalize_error(
        &self,
        msg: &Message,
        process_span: &Span,
        err: TxError,
        delivery_count: i64,
        total_start: Instant,
    ) {
        match err.action {
            AckAction::Ack => {
                let _ = ack_message(msg).await;
            }
            AckAction::Nack => nack_message(msg).await,
        }

        let dur_total = total_start.elapsed();
        self.metrics
            .record_stage_duration(&self.chain_id, "total", dur_total.as_secs_f64());
        self.metrics
            .record_processed(&self.chain_id, "error", err.error_type);
        process_span.record("outcome", "error");

        error!(
            event = "egress_tx_failed",
            chain_id = %self.chain_id,
            tx_id = ?err.tx_id,
            tx_hash = ?err.tx_hash,
            delivery_count,
            error_stage = err.stage,
            error_type = err.error_type,
            error_msg = %err.message,
            dur_total_ms = dur_total.as_millis() as u64,
            action = err.action.as_str(),
        );
    }
}

struct PreparedTx {
    to_kind: TxKind,
    value: U256,
    data: Bytes,
    gas_limit: u64,
}

struct TxStats {
    tx_id: Uuid,
    tx_hash: String,
    nonce: u64,
    gas_limit: u64,
}

struct TxError {
    stage: &'static str,
    error_type: &'static str,
    message: String,
    action: AckAction,
    tx_id: Option<Uuid>,
    tx_hash: Option<String>,
}

impl TxError {
    fn decode(stage: &'static str, message: impl Into<String>, tx_id: Option<Uuid>) -> Self {
        Self {
            stage,
            error_type: "decode",
            message: message.into(),
            action: AckAction::Ack,
            tx_id,
            tx_hash: None,
        }
    }

    fn rpc(stage: &'static str, message: impl Into<String>, tx_id: Uuid) -> Self {
        Self {
            stage,
            error_type: "rpc",
            message: message.into(),
            action: AckAction::Nack,
            tx_id: Some(tx_id),
            tx_hash: None,
        }
    }

    fn vault(stage: &'static str, message: impl Into<String>, tx_id: Uuid) -> Self {
        Self {
            stage,
            error_type: "vault",
            message: message.into(),
            action: AckAction::Nack,
            tx_id: Some(tx_id),
            tx_hash: None,
        }
    }

    fn db(
        stage: &'static str,
        message: impl Into<String>,
        tx_id: Uuid,
        tx_hash: Option<&str>,
    ) -> Self {
        Self {
            stage,
            error_type: "db",
            message: message.into(),
            action: AckAction::Nack,
            tx_id: Some(tx_id),
            tx_hash: tx_hash.map(str::to_string),
        }
    }
}

enum AckAction {
    Ack,
    Nack,
}

impl AckAction {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Ack => "ack",
            Self::Nack => "nack",
        }
    }
}

async fn ack_message(msg: &Message) -> Result<(), async_nats::Error> {
    let ack_span = info_span!("nats.ack");
    async { msg.ack().await }.instrument(ack_span).await
}

async fn nack_message(msg: &Message) {
    let nack_span = info_span!("nats.nack");
    let _ = async { msg.ack_with(AckKind::Nak(None)).await }
        .instrument(nack_span)
        .await;
}
