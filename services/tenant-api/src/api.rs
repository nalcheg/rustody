use axum::{extract::State, routing::post, Json, Router};
use rustody_api_utils::{AppError, AppState, ErrorResponse, TenantAuth};
use rustody_core::{derivation_path_for_network, VaultError};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use uuid::Uuid;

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
    .fetch_one(&state.pool)
    .await?
    .unwrap_or(0);

    let derivation_path = derivation_path_for_network(&payload.network_id, existing_count as u32)
        .ok_or_else(|| {
        AppError::BadRequest(format!("Unsupported network_id: {}", payload.network_id))
    })?;

    let vault_resp = match state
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
    .await?;

    Ok(Json(CreateAddressResponse {
        id: address_id,
        address: vault_resp.address,
    }))
}
