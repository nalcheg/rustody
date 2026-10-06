use axum::{
    extract::State,
    http::StatusCode,
    routing::post,
    Json, Router,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use utoipa::ToSchema;

pub fn router(pool: PgPool) -> Router {
    Router::new()
        .route("/addresses", post(create_address))
        .with_state(pool)
}

#[derive(Deserialize, ToSchema)]
pub struct CreateAddressRequest {
    pub network_id: String,
}

#[derive(Serialize, ToSchema)]
pub struct CreateAddressResponse {
    pub address: String,
}

/// Create a new address for a specific network
#[utoipa::path(
    post,
    path = "/addresses",
    request_body = CreateAddressRequest,
    responses(
        (status = 200, description = "Address created successfully", body = CreateAddressResponse),
        (status = 401, description = "Unauthorized"),
        (status = 500, description = "Internal Server Error")
    ),
    security(
        ("apiKeyAuth" = [])
    )
)]
pub async fn create_address(
    State(_pool): State<PgPool>,
    Json(payload): Json<CreateAddressRequest>,
) -> Result<Json<CreateAddressResponse>, StatusCode> {
    // Stub implementation
    Ok(Json(CreateAddressResponse {
        address: format!("stub_address_for_{}", payload.network_id),
    }))
}
