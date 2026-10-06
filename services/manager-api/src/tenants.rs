use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::post,
    Json, Router,
};
use rand::Rng;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use std::env;
use tracing::error;
use utoipa::ToSchema;
use uuid::Uuid;

pub fn router(pool: PgPool) -> Router {
    Router::new()
        .route("/tenants", post(create_tenant))
        .with_state(pool)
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

fn generate_api_key() -> (String, String) {
    let mut key_bytes = [0u8; 32];
    rand::rng().fill_bytes(&mut key_bytes);
    let api_key = format!("rt_{}", hex::encode(key_bytes));
    
    let mut hasher = Sha256::new();
    hasher.update(api_key.as_bytes());
    let api_key_hash = hex::encode(hasher.finalize());
    
    (api_key, api_key_hash)
}

/// Create a new tenant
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
    State(pool): State<PgPool>,
    headers: HeaderMap,
    Json(payload): Json<CreateTenantRequest>,
) -> Result<Json<CreateTenantResponse>, StatusCode> {
    let admin_key = env::var("ADMIN_API_KEY").unwrap_or_else(|_| "secret".into());
    let auth_header = headers.get("Authorization").and_then(|h| h.to_str().ok());
    
    if auth_header != Some(&format!("Bearer {}", admin_key)) {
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
    .execute(&pool)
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
