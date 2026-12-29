use axum::{
    extract::{FromRef, State},
    routing::post,
    Json, Router,
};
use bigdecimal::BigDecimal;
use rustody_api_utils::{AppError, AppState, ErrorResponse, TenantAuth};
use rustody_chains::tron::validate_tron_address;
use rustody_core::{
    default_dust_limit_for_chain, derivation_path_for_network, is_utxo_chain, EvmTxRequestPayload,
    TronTxRequestPayload, UtxoTxRequestPayload, VaultError,
};
use rustody_telemetry::{inject_nats_context, EgressTxMetrics};
use serde::{Deserialize, Serialize};
use std::str::FromStr;
use tracing::{info_span, Instrument};
use utoipa::ToSchema;
use uuid::Uuid;

use crate::cache::SystemCache;

#[derive(Clone)]
pub struct TenantAppState {
    pub base: AppState,
    pub cache: SystemCache,
    pub jetstream: async_nats::jetstream::Context,
    pub metrics: EgressTxMetrics,
}

impl FromRef<TenantAppState> for AppState {
    fn from_ref(state: &TenantAppState) -> Self {
        state.base.clone()
    }
}

pub fn router(state: TenantAppState) -> Router {
    Router::new()
        .route("/addresses", post(create_address))
        .route("/createtx", post(create_tx))
        .with_state(state)
}

#[derive(Deserialize, ToSchema)]
pub struct CreateAddressRequest {
    pub network_id: String,
}

#[derive(Serialize, ToSchema)]
pub struct CreateAddressResponse {
    pub id: Uuid,
    pub address: String,
}

#[utoipa::path(
    post,
    path = "/addresses",
    request_body = CreateAddressRequest,
    responses(
        (status = 200, description = "Address created successfully", body = CreateAddressResponse),
        (status = 400, description = "Bad Request", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 500, description = "Internal Server Error", body = ErrorResponse)
    ),
    security(
        ("apiKeyAuth" = [])
    )
)]
pub async fn create_address(
    State(state): State<TenantAppState>,
    TenantAuth(tenant_id): TenantAuth,
    Json(payload): Json<CreateAddressRequest>,
) -> Result<Json<CreateAddressResponse>, AppError> {
    let existing_count: i64 = sqlx::query_scalar!(
        r#"
        SELECT COUNT(*) FROM addresses WHERE tenant_id = $1 AND network_id = $2
        "#,
        tenant_id,
        payload.network_id
    )
    .fetch_one(&state.base.pool)
    .await?
    .unwrap_or(0);

    let derivation_path = derivation_path_for_network(&payload.network_id, existing_count as u32)
        .ok_or_else(|| {
        AppError::BadRequest(format!("Unsupported network_id: {}", payload.network_id))
    })?;

    let vault_resp = match state
        .base
        .vault
        .derive_address(&payload.network_id, tenant_id, &derivation_path)
        .await
    {
        Ok(data) => data,
        Err(VaultError::KeyNotFound) => {
            return Err(AppError::BadRequest(
                "Extended key has not been initialized for this tenant and network".into(),
            ));
        }
        Err(e) => return Err(AppError::Vault(e)),
    };

    let address_id = Uuid::new_v4();

    sqlx::query!(
        r#"
        INSERT INTO addresses (id, tenant_id, network_id, address_hash, derivation_path)
        VALUES ($1, $2, $3, $4, $5)
        "#,
        address_id,
        tenant_id,
        payload.network_id,
        vault_resp.address,
        derivation_path
    )
    .execute(&state.base.pool)
    .await?;

    Ok(Json(CreateAddressResponse {
        id: address_id,
        address: vault_resp.address,
    }))
}

#[derive(Deserialize, ToSchema)]
pub struct CreateTxRequest {
    pub id: Uuid,
    pub chain_id: String,
    pub asset_id: String,
    pub amount: String,
    pub from_address: Option<String>,
    pub to_address: String,
}

#[derive(Serialize, ToSchema)]
pub struct CreateTxResponse {
    pub id: Uuid,
    pub status: String,
}

fn parse_amount_to_base_units(
    amount_str: &str,
    decimals: u32,
) -> Result<alloy::primitives::U256, AppError> {
    let trimmed = amount_str.trim();
    if trimmed.is_empty() {
        return Err(AppError::BadRequest("Amount cannot be empty".into()));
    }

    let parts: Vec<&str> = trimmed.split('.').collect();
    if parts.len() > 2 {
        return Err(AppError::BadRequest("Invalid amount format".into()));
    }

    let whole_str = parts[0];
    let frac_str = if parts.len() == 2 { parts[1] } else { "" };

    if !whole_str.chars().all(|c| c.is_ascii_digit())
        || (!frac_str.is_empty() && !frac_str.chars().all(|c| c.is_ascii_digit()))
    {
        return Err(AppError::BadRequest("Amount must be numeric".into()));
    }

    if frac_str.len() > decimals as usize {
        return Err(AppError::BadRequest(format!(
            "Fractional digits exceed asset decimals ({})",
            decimals
        )));
    }

    let whole: alloy::primitives::U256 = if whole_str.is_empty() {
        alloy::primitives::U256::ZERO
    } else {
        alloy::primitives::U256::from_str(whole_str)
            .map_err(|_| AppError::BadRequest("Integer part of amount is too large".into()))?
    };

    let multiplier = alloy::primitives::U256::from(10).pow(alloy::primitives::U256::from(decimals));
    let base_from_whole = whole
        .checked_mul(multiplier)
        .ok_or_else(|| AppError::BadRequest("Amount overflow".into()))?;

    let padded_frac = format!("{:0<width$}", frac_str, width = decimals as usize);
    let frac: alloy::primitives::U256 = if padded_frac.is_empty() {
        alloy::primitives::U256::ZERO
    } else {
        alloy::primitives::U256::from_str(&padded_frac)
            .map_err(|_| AppError::BadRequest("Fractional part conversion failed".into()))?
    };

    let total = base_from_whole
        .checked_add(frac)
        .ok_or_else(|| AppError::BadRequest("Amount overflow".into()))?;

    if total == alloy::primitives::U256::ZERO {
        return Err(AppError::BadRequest(
            "Amount must be greater than zero".into(),
        ));
    }

    Ok(total)
}

fn is_valid_evm_address(addr: &str) -> bool {
    let clean = addr.strip_prefix("0x").unwrap_or(addr);
    clean.len() == 40 && clean.chars().all(|c| c.is_ascii_hexdigit())
}

fn is_valid_utxo_address(chain_id: &str, addr: &str) -> bool {
    let trimmed = addr.trim();
    match chain_id {
        "btc" => validate_segwit_address(trimmed, "bc"),
        "btc-testnet3" | "btc-testnet4" => validate_segwit_address(trimmed, "tb"),
        "btc-regtest" => validate_segwit_address(trimmed, "bcrt"),
        "ltc" => validate_segwit_address(trimmed, "ltc"),
        "ltc-testnet" => validate_segwit_address(trimmed, "tltc"),
        "ltc-regtest" => validate_segwit_address(trimmed, "rltc"),
        "doge" => validate_base58check_p2pkh(trimmed, 0x1e),
        "doge-testnet" => validate_base58check_p2pkh(trimmed, 0x71),
        "doge-regtest" => validate_base58check_p2pkh(trimmed, 0x6f),
        _ => false,
    }
}

fn validate_segwit_address(addr: &str, expected_hrp: &str) -> bool {
    let Ok((hrp, _version, program)) = bech32::segwit::decode(addr) else {
        return false;
    };
    hrp.as_str().eq_ignore_ascii_case(expected_hrp) && !program.is_empty()
}

fn validate_base58check_p2pkh(addr: &str, expected_version: u8) -> bool {
    let Ok(decoded) = bs58::decode(addr).with_check(None).into_vec() else {
        return false;
    };
    decoded.len() == 21 && decoded[0] == expected_version
}

#[utoipa::path(
    post,
    path = "/createtx",
    request_body = CreateTxRequest,
    responses(
        (status = 200, description = "Transaction queued and published successfully", body = CreateTxResponse),
        (status = 400, description = "Bad Request", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 409, description = "Conflict (duplicate tx id)", body = ErrorResponse),
        (status = 503, description = "Service Unavailable (NATS broker unreachable)", body = ErrorResponse),
        (status = 500, description = "Internal Server Error", body = ErrorResponse)
    ),
    security(
        ("apiKeyAuth" = [])
    )
)]
pub async fn create_tx(
    State(state): State<TenantAppState>,
    TenantAuth(tenant_id): TenantAuth,
    Json(payload): Json<CreateTxRequest>,
) -> Result<Json<CreateTxResponse>, AppError> {
    let chain_id = payload.chain_id.clone();
    let metrics = state.metrics.clone();
    let span = info_span!(
        "tx.create",
        tx.id = %payload.id,
        tenant.id = %tenant_id,
        chain.id = %payload.chain_id,
        asset.id = %payload.asset_id,
        outcome = tracing::field::Empty,
    );

    let result = create_tx_inner(state, tenant_id, payload)
        .instrument(span.clone())
        .await;

    match &result {
        Ok(_) => {
            span.record("outcome", "queued");
            metrics.record_request(&chain_id, "queued");
        }
        Err(_) => {
            span.record("outcome", "error");
            metrics.record_request(&chain_id, "error");
        }
    }

    result
}

async fn create_tx_inner(
    state: TenantAppState,
    tenant_id: Uuid,
    payload: CreateTxRequest,
) -> Result<Json<CreateTxResponse>, AppError> {
    if payload.chain_id.trim().is_empty() {
        return Err(AppError::BadRequest("chain_id cannot be empty".into()));
    }
    if payload.asset_id.trim().is_empty() {
        return Err(AppError::BadRequest("asset_id cannot be empty".into()));
    }

    let chain = state.cache.get_chain(&payload.chain_id).ok_or_else(|| {
        AppError::BadRequest(format!("Unsupported chain_id: {}", payload.chain_id))
    })?;

    let asset = state
        .cache
        .get_asset(&payload.chain_id, &payload.asset_id)
        .ok_or_else(|| {
            AppError::BadRequest(format!(
                "Asset '{}' not found on chain '{}'",
                payload.asset_id, payload.chain_id
            ))
        })?;

    if is_utxo_chain(&payload.chain_id) {
        return create_utxo_tx(
            state,
            tenant_id,
            payload,
            &chain.network_id,
            asset.decimals as u32,
        )
        .await;
    }

    if chain.network_id == "tron" {
        return create_tron_tx(
            state,
            tenant_id,
            payload,
            &chain.network_id,
            asset.contract_address.clone(),
            asset.decimals as u32,
        )
        .await;
    }

    let from_address = payload
        .from_address
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| AppError::BadRequest("from_address is required for EVM chains".into()))?;

    if !is_valid_evm_address(from_address) {
        return Err(AppError::BadRequest("Invalid from_address format".into()));
    }
    if !is_valid_evm_address(&payload.to_address) {
        return Err(AppError::BadRequest("Invalid to_address format".into()));
    }

    let base_amount_u256 = parse_amount_to_base_units(&payload.amount, asset.decimals as u32)?;
    let base_amount_str = base_amount_u256.to_string();
    let base_amount_bigdec = BigDecimal::from_str(&base_amount_str)
        .map_err(|e| AppError::Internal(format!("Failed to parse BigDecimal: {}", e)))?;

    let from_lower = from_address.to_lowercase();
    let sender_row = sqlx::query!(
        r#"
        SELECT id, derivation_path
        FROM addresses
        WHERE tenant_id = $1 AND LOWER(address_hash) = $2
        "#,
        tenant_id,
        from_lower
    )
    .fetch_optional(&state.base.pool)
    .await?;

    let sender = sender_row.ok_or_else(|| {
        AppError::BadRequest("from_address does not belong to the authenticated tenant".into())
    })?;

    let nats_topic = format!("evm.tx.request.{}", payload.chain_id);
    let nats_payload = EvmTxRequestPayload {
        id: payload.id,
        chain_id: payload.chain_id.clone(),
        network_id: chain.network_id.clone(),
        asset_contract_address: asset.contract_address.clone(),
        from_address: from_address.to_string(),
        to_address: payload.to_address.clone(),
        amount: base_amount_str,
        derivation_path: sender.derivation_path,
        tenant_id,
    };

    let serialized_nats = serde_json::to_vec(&nats_payload)
        .map_err(|e| AppError::Internal(format!("Failed to serialize NATS message: {}", e)))?;

    queue_and_publish_egress_tx(
        &state,
        payload.id,
        tenant_id,
        &payload.chain_id,
        Some(sender.id),
        &payload.to_address,
        base_amount_bigdec,
        &payload.asset_id,
        nats_topic,
        serialized_nats,
    )
    .await
}

async fn create_utxo_tx(
    state: TenantAppState,
    tenant_id: Uuid,
    payload: CreateTxRequest,
    network_id: &str,
    decimals: u32,
) -> Result<Json<CreateTxResponse>, AppError> {
    if decimals > 8 {
        return Err(AppError::BadRequest(format!(
            "Unsupported UTXO asset decimals: {}",
            decimals
        )));
    }
    if !is_valid_utxo_address(&payload.chain_id, &payload.to_address) {
        return Err(AppError::BadRequest(format!(
            "Invalid to_address format for chain '{}'",
            payload.chain_id
        )));
    }

    let base_amount_u256 = parse_amount_to_base_units(&payload.amount, decimals)?;
    let amount_u64: u64 = base_amount_u256
        .try_into()
        .map_err(|_| AppError::BadRequest("Amount exceeds maximum supported satoshis".into()))?;

    let dust_limit = default_dust_limit_for_chain(&payload.chain_id).unwrap_or(546);
    if amount_u64 < dust_limit {
        return Err(AppError::BadRequest(format!(
            "Amount must be at least dust limit ({} base units)",
            dust_limit
        )));
    }

    let base_amount_bigdec = BigDecimal::from(amount_u64);
    let env_prefix = payload.chain_id.to_uppercase().replace('-', "_");
    let stream_name = format!("UTXO_TX_REQUEST_{}", env_prefix);
    let nats_topic = format!("utxo.tx.request.{}", payload.chain_id);

    state
        .jetstream
        .get_or_create_stream(async_nats::jetstream::stream::Config {
            name: stream_name,
            subjects: vec![nats_topic.clone()],
            max_age: std::time::Duration::from_secs(86400),
            ..Default::default()
        })
        .await
        .map_err(|e| {
            AppError::ServiceUnavailable(format!("Failed to initialize NATS stream: {}", e))
        })?;

    let nats_payload = UtxoTxRequestPayload {
        id: payload.id,
        tenant_id,
        chain_id: payload.chain_id.clone(),
        network_id: network_id.to_string(),
        asset_id: payload.asset_id.clone(),
        to_address: payload.to_address.clone(),
        amount: amount_u64,
    };

    let serialized_nats = serde_json::to_vec(&nats_payload)
        .map_err(|e| AppError::Internal(format!("Failed to serialize NATS message: {}", e)))?;

    queue_and_publish_egress_tx(
        &state,
        payload.id,
        tenant_id,
        &payload.chain_id,
        None,
        &payload.to_address,
        base_amount_bigdec,
        &payload.asset_id,
        nats_topic,
        serialized_nats,
    )
    .await
}

async fn create_tron_tx(
    state: TenantAppState,
    tenant_id: Uuid,
    payload: CreateTxRequest,
    network_id: &str,
    contract_address: Option<String>,
    decimals: u32,
) -> Result<Json<CreateTxResponse>, AppError> {
    let from_address = payload
        .from_address
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| AppError::BadRequest("from_address is required for TRON chains".into()))?;

    if !validate_tron_address(from_address) {
        return Err(AppError::BadRequest("Invalid TRON from_address".into()));
    }
    if !validate_tron_address(&payload.to_address) {
        return Err(AppError::BadRequest("Invalid TRON to_address".into()));
    }

    let base_amount_u256 = parse_amount_to_base_units(&payload.amount, decimals)?;
    let base_amount_str = base_amount_u256.to_string();
    let base_amount_bigdec = BigDecimal::from_str(&base_amount_str)
        .map_err(|e| AppError::Internal(format!("Failed to parse BigDecimal: {}", e)))?;

    let sender_row: Option<(Uuid, String)> = sqlx::query_as(
        r#"
        SELECT id, derivation_path
        FROM addresses
        WHERE tenant_id = $1 AND network_id = 'tron' AND address_hash = $2
        "#,
    )
    .bind(tenant_id)
    .bind(from_address.trim())
    .fetch_optional(&state.base.pool)
    .await?;

    let (sender_id, derivation_path) = sender_row.ok_or_else(|| {
        AppError::BadRequest("from_address does not belong to the authenticated tenant".into())
    })?;

    let env_prefix = payload.chain_id.to_uppercase().replace('-', "_");
    let stream_name = format!("TRON_TX_REQUEST_{}", env_prefix);
    let nats_topic = format!("tron.tx.request.{}", payload.chain_id);

    state
        .jetstream
        .get_or_create_stream(async_nats::jetstream::stream::Config {
            name: stream_name,
            subjects: vec![nats_topic.clone()],
            max_age: std::time::Duration::from_secs(86400),
            ..Default::default()
        })
        .await
        .map_err(|e| {
            AppError::ServiceUnavailable(format!("Failed to initialize NATS stream: {}", e))
        })?;

    let nats_payload = TronTxRequestPayload {
        id: payload.id,
        tenant_id,
        chain_id: payload.chain_id.clone(),
        network_id: network_id.to_string(),
        asset_id: payload.asset_id.clone(),
        contract_address,
        from_address: from_address.trim().to_string(),
        derivation_path,
        to_address: payload.to_address.trim().to_string(),
        amount: base_amount_str,
    };

    let serialized_nats = serde_json::to_vec(&nats_payload)
        .map_err(|e| AppError::Internal(format!("Failed to serialize NATS message: {}", e)))?;

    queue_and_publish_egress_tx(
        &state,
        payload.id,
        tenant_id,
        &payload.chain_id,
        Some(sender_id),
        payload.to_address.trim(),
        base_amount_bigdec,
        &payload.asset_id,
        nats_topic,
        serialized_nats,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn queue_and_publish_egress_tx(
    state: &TenantAppState,
    tx_id: Uuid,
    tenant_id: Uuid,
    chain_id: &str,
    address_id: Option<Uuid>,
    to_address: &str,
    amount: BigDecimal,
    asset_id: &str,
    nats_topic: String,
    serialized_nats: Vec<u8>,
) -> Result<Json<CreateTxResponse>, AppError> {
    let mut db_tx = state.base.pool.begin().await?;

    let insert_result = sqlx::query(
        r#"
        INSERT INTO egress_transactions (
            id, tenant_id, chain_id, address_id, tx_hash, to_address,
            amount, asset_id, block_number, status, created_at, updated_at
        )
        VALUES ($1, $2, $3, $4, NULL, $5, $6, $7, NULL, 'QUEUED'::transaction_status, NOW(), NOW())
        "#,
    )
    .bind(tx_id)
    .bind(tenant_id)
    .bind(chain_id)
    .bind(address_id)
    .bind(to_address)
    .bind(amount)
    .bind(asset_id)
    .execute(&mut *db_tx)
    .await;

    if let Err(e) = insert_result {
        if let sqlx::Error::Database(ref db_err) = e {
            if db_err.is_unique_violation() {
                return Err(AppError::Conflict(format!(
                    "Transaction with id '{}' already exists",
                    tx_id
                )));
            }
        }
        return Err(AppError::Database(e));
    }

    let mut headers = async_nats::HeaderMap::new();
    inject_nats_context(&mut headers);

    match state
        .jetstream
        .publish_with_headers(nats_topic, headers, serialized_nats.into())
        .await
    {
        Ok(ack_future) => {
            if let Err(e) = ack_future.await {
                let _ = db_tx.rollback().await;
                return Err(AppError::ServiceUnavailable(format!(
                    "Failed to receive NATS JetStream ack: {}",
                    e
                )));
            }
        }
        Err(e) => {
            let _ = db_tx.rollback().await;
            return Err(AppError::ServiceUnavailable(format!(
                "Failed to publish to NATS JetStream: {}",
                e
            )));
        }
    }

    db_tx.commit().await?;

    Ok(Json(CreateTxResponse {
        id: tx_id,
        status: "QUEUED".into(),
    }))
}
