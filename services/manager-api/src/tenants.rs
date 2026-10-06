use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    routing::post,
    Json, Router,
};
use rand::Rng;
use rustody_core::{derivation_path_for_network, VaultClient, VaultError};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use std::env;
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

fn verify_admin_auth(headers: &HeaderMap) -> bool {
    let admin_key = env::var("ADMIN_API_KEY").unwrap_or_else(|_| "secret".into());
    let auth_header = headers.get("Authorization").and_then(|h| h.to_str().ok());
    auth_header == Some(&format!("Bearer {}", admin_key))
}

#[utoipa::path(
    post,
    path = "/tenants",
    request_body = CreateTenantRequest,
    responses(
        (status = 200, description = "Tenant created successfully", body = CreateTenantResponse),
        (status = 401, description = "Unauthorized"),
        (status = 500, description = "Internal Server Error")
    ),
    security(
        ("bearerAuth" = [])
    )
)]
pub async fn create_tenant(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(payload): Json<CreateTenantRequest>,
) -> Result<Json<CreateTenantResponse>, StatusCode> {
    if !verify_admin_auth(&headers) {
        return Err(StatusCode::UNAUTHORIZED);
    }

    let (api_key, api_key_hash) = generate_api_key();
    let tenant_id = Uuid::new_v4();

    let result = sqlx::query!(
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
    .await;

    match result {
        Ok(_) => Ok(Json(CreateTenantResponse {
            id: tenant_id,
            name: payload.name,
            api_key,
        })),
        Err(e) => {
            error!(error = %e, "Failed to create tenant");
            Err(StatusCode::INTERNAL_SERVER_ERROR)
        }
    }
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
        (status = 400, description = "Bad Request"),
        (status = 401, description = "Unauthorized"),
        (status = 404, description = "Tenant Not Found"),
        (status = 409, description = "Key already exists"),
        (status = 500, description = "Internal Server Error")
    ),
    security(
        ("bearerAuth" = [])
    )
)]
pub async fn create_tenant_key(
    State(state): State<AppState>,
    Path(tenant_id): Path<Uuid>,
    headers: HeaderMap,
    Json(payload): Json<CreateTenantKeyRequest>,
) -> Result<Json<CreateTenantKeyResponse>, StatusCode> {
    if !verify_admin_auth(&headers) {
        return Err(StatusCode::UNAUTHORIZED);
    }

    let derivation_path = match derivation_path_for_network(&payload.network_id, 0) {
        Some(path) => path,
        None => return Err(StatusCode::BAD_REQUEST),
    };

    let tenant = sqlx::query!(
        r#"
        SELECT name FROM tenants WHERE id = $1
        "#,
        tenant_id
    )
    .fetch_optional(&state.pool)
    .await
    .map_err(|e| {
        error!(error = %e, "Database query failed");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    let tenant_record = match tenant {
        Some(record) => record,
        None => return Err(StatusCode::NOT_FOUND),
    };

    match state
        .vault
        .create_key(
            &payload.network_id,
            tenant_id,
            &derivation_path,
            Some(&tenant_record.name),
        )
        .await
    {
        Ok(_) => Ok(Json(CreateTenantKeyResponse {
            tenant_id,
            status: "created".into(),
        })),
        Err(VaultError::KeyAlreadyExists) => Err(StatusCode::CONFLICT),
        Err(e) => {
            error!(error = %e, "Failed to create key in vault");
            Err(StatusCode::INTERNAL_SERVER_ERROR)
        }
    }
}
