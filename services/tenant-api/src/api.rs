use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::post,
    Json, Router,
};
use rustody_core::{derivation_path_for_network, VaultClient, VaultError};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use tracing::error;
use utoipa::ToSchema;
use uuid::Uuid;

#[derive(Clone)]
pub struct AppState {
    pub pool: PgPool,
    pub vault: VaultClient,
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/addresses", post(create_address))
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

#[derive(Serialize, ToSchema)]
pub struct ErrorResponse {
    pub error: String,
}

async fn authenticate_tenant(
    pool: &PgPool,
    headers: &HeaderMap,
) -> Result<Uuid, (StatusCode, Json<ErrorResponse>)> {
    let api_key = headers
        .get("X-API-Key")
        .and_then(|h| h.to_str().ok())
        .ok_or_else(|| {
            (
                StatusCode::UNAUTHORIZED,
                Json(ErrorResponse {
                    error: "Missing or invalid X-API-Key header".into(),
                }),
            )
        })?;

    let mut hasher = Sha256::new();
    hasher.update(api_key.as_bytes());
    let api_key_hash = hex::encode(hasher.finalize());

    let record = sqlx::query!(
        r#"
        SELECT id FROM tenants WHERE api_key_hash = $1
        "#,
        api_key_hash
    )
    .fetch_optional(pool)
    .await
    .map_err(|e| {
        error!(error = %e, "Failed to query tenant authentication");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: "Internal server error".into(),
            }),
        )
    })?;

    match record {
        Some(row) => Ok(row.id),
        None => Err((
            StatusCode::UNAUTHORIZED,
            Json(ErrorResponse {
                error: "Invalid API key".into(),
            }),
        )),
    }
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
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(payload): Json<CreateAddressRequest>,
) -> Result<Json<CreateAddressResponse>, (StatusCode, Json<ErrorResponse>)> {
    let tenant_id = authenticate_tenant(&state.pool, &headers).await?;

    let existing_count: i64 = sqlx::query_scalar!(
        r#"
        SELECT COUNT(*) FROM addresses WHERE tenant_id = $1 AND network_id = $2
        "#,
        tenant_id,
        payload.network_id
    )
    .fetch_one(&state.pool)
    .await
    .map_err(|e| {
        error!(error = %e, "Failed to query existing addresses count");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: "Database error".into(),
            }),
        )
    })?
    .unwrap_or(0);

    let derivation_path =
        match derivation_path_for_network(&payload.network_id, existing_count as u32) {
            Some(path) => path,
            None => {
                return Err((
                    StatusCode::BAD_REQUEST,
                    Json(ErrorResponse {
                        error: format!("Unsupported network_id: {}", payload.network_id),
                    }),
                ));
            }
        };

    let vault_resp = match state
        .vault
        .derive_address(&payload.network_id, tenant_id, &derivation_path)
        .await
    {
        Ok(data) => data,
        Err(VaultError::KeyNotFound) => {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: "Extended key has not been initialized for this tenant and network"
                        .into(),
                }),
            ));
        }
        Err(e) => {
            error!(error = %e, "Failed to derive address in vault");
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ErrorResponse {
                    error: "Failed to derive address".into(),
                }),
            ));
        }
    };

    let address_id = Uuid::new_v4();

    sqlx::query!(
        r#"
        INSERT INTO addresses (id, tenant_id, network_id, address_hash, derivation_path_reference)
        VALUES ($1, $2, $3, $4, $5)
        "#,
        address_id,
        tenant_id,
        payload.network_id,
        vault_resp.address,
        derivation_path
    )
    .execute(&state.pool)
    .await
    .map_err(|e| {
        error!(error = %e, "Failed to store address in database");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: "Failed to persist address".into(),
            }),
        )
    })?;

    Ok(Json(CreateAddressResponse {
        id: address_id,
        address: vault_resp.address,
    }))
}
