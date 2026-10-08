use axum::{
    extract::{Path, State},
    routing::post,
    Json, Router,
};
use rand::Rng;
use rustody_api_utils::{AppError, AppState, ErrorResponse, ManagerAuth};
use rustody_core::VaultError;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use utoipa::ToSchema;
use uuid::Uuid;

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/tenants", post(create_tenant))
        .route("/tenants/{id}/keys", post(create_tenant_key))
        .with_state(state)
}

#[derive(Deserialize, ToSchema)]
pub struct CreateTenantRequest {
    pub name: String,
    pub parent_tenant_id: Option<Uuid>,
}

#[derive(Serialize, ToSchema)]
pub struct CreateTenantResponse {
    pub id: Uuid,
    pub name: String,
    pub api_key: String,
}

#[derive(Deserialize, ToSchema)]
pub struct CreateTenantKeyRequest {
    pub network_id: String,
}

#[derive(Serialize, ToSchema)]
pub struct CreateTenantKeyResponse {
    pub tenant_id: Uuid,
    pub status: String,
}

fn generate_api_key() -> (String, String) {
    let mut key_bytes = [0u8; 32];
    rand::rng().fill_bytes(&mut key_bytes);
    let api_key = format!("rt_{}", hex::encode(key_bytes));

    let mut hasher = Sha256::new();
    hasher.update(api_key.as_bytes());
    let api_key_hash = hex::encode(hasher.finalize());

    (api_key, api_key_hash)
}

#[utoipa::path(
    post,
    path = "/tenants",
    request_body = CreateTenantRequest,
    responses(
        (status = 200, description = "Tenant created successfully", body = CreateTenantResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 500, description = "Internal Server Error", body = ErrorResponse)
    ),
    security(
        ("bearerAuth" = [])
    )
)]
pub async fn create_tenant(
    State(state): State<AppState>,
    ManagerAuth: ManagerAuth,
    Json(payload): Json<CreateTenantRequest>,
) -> Result<Json<CreateTenantResponse>, AppError> {
    let (api_key, api_key_hash) = generate_api_key();
    let tenant_id = Uuid::new_v4();

    sqlx::query!(
        r#"
        INSERT INTO tenants (id, name, parent_tenant_id, api_key_hash)
        VALUES ($1, $2, $3, $4)
        "#,
        tenant_id,
        payload.name,
        payload.parent_tenant_id,
        api_key_hash
    )
    .execute(&state.pool)
    .await?;

    Ok(Json(CreateTenantResponse {
        id: tenant_id,
        name: payload.name,
        api_key,
    }))
}

#[utoipa::path(
    post,
    path = "/tenants/{id}/keys",
    params(
        ("id" = Uuid, Path, description = "Tenant UUID")
    ),
    request_body = CreateTenantKeyRequest,
    responses(
        (status = 200, description = "Tenant key created successfully", body = CreateTenantKeyResponse),
        (status = 400, description = "Bad Request", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 404, description = "Tenant Not Found", body = ErrorResponse),
        (status = 409, description = "Key already exists", body = ErrorResponse),
        (status = 500, description = "Internal Server Error", body = ErrorResponse)
    ),
    security(
        ("bearerAuth" = [])
    )
)]
pub async fn create_tenant_key(
    State(state): State<AppState>,
    ManagerAuth: ManagerAuth,
    Path(tenant_id): Path<Uuid>,
    Json(payload): Json<CreateTenantKeyRequest>,
) -> Result<Json<CreateTenantKeyResponse>, AppError> {
    if rustody_core::coin_type_for_network(&payload.network_id).is_none() {
        return Err(AppError::BadRequest("Invalid network_id".into()));
    }

    let tenant_record = sqlx::query!(
        r#"
        SELECT name FROM tenants WHERE id = $1
        "#,
        tenant_id
    )
    .fetch_optional(&state.pool)
    .await?
    .ok_or(AppError::NotFound)?;

    match state
        .vault
        .create_key(&payload.network_id, tenant_id, Some(&tenant_record.name))
        .await
    {
        Ok(_) => Ok(Json(CreateTenantKeyResponse {
            tenant_id,
            status: "created".into(),
        })),
        Err(VaultError::KeyAlreadyExists) => Err(AppError::Conflict("Key already exists".into())),
        Err(e) => Err(AppError::Vault(e)),
    }
}
