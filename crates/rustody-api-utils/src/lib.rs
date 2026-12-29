use axum::{
    extract::{FromRef, FromRequestParts},
    http::request::Parts,
    http::StatusCode,
    response::{IntoResponse, Response},
    Json, Router,
};
use rustody_core::VaultClient;
use serde::Serialize;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use std::net::SocketAddr;
use anyhow::Context;
use thiserror::Error;
use tower_http::trace::TraceLayer;
use tracing::{error, info, Level};
use utoipa_swagger_ui::SwaggerUi;
use uuid::Uuid;

#[derive(Clone)]
pub struct AppState {
    pub pool: PgPool,
    pub vault: VaultClient,
}

#[derive(Debug, Error)]
pub enum AppError {
    #[error("Database error: {0}")]
    Database(#[from] sqlx::Error),

    #[error("Vault error: {0}")]
    Vault(#[from] rustody_core::VaultError),

    #[error("Unauthorized")]
    Unauthorized,

    #[error("Bad Request: {0}")]
    BadRequest(String),

    #[error("Not Found")]
    NotFound,

    #[error("Conflict: {0}")]
    Conflict(String),

    #[error("Service Unavailable: {0}")]
    ServiceUnavailable(String),

    #[error("Internal Server Error: {0}")]
    Internal(String),
}

use utoipa::ToSchema;
use rustody_db::{run_fixtures, run_migrations};

#[derive(Serialize, ToSchema)]
pub struct ErrorResponse {
    pub error: String,
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let (status, error_message) = match self {
            AppError::Database(e) => {
                error!("Database error: {}", e);
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Internal server error".to_string(),
                )
            }
            AppError::Vault(e) => {
                error!("Vault error: {}", e);
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Internal server error".to_string(),
                )
            }
            AppError::Unauthorized => (StatusCode::UNAUTHORIZED, "Unauthorized".to_string()),
            AppError::BadRequest(msg) => (StatusCode::BAD_REQUEST, msg),
            AppError::NotFound => (StatusCode::NOT_FOUND, "Not found".to_string()),
            AppError::Conflict(msg) => (StatusCode::CONFLICT, msg),
            AppError::ServiceUnavailable(msg) => (StatusCode::SERVICE_UNAVAILABLE, msg),
            AppError::Internal(msg) => {
                error!("Internal error: {}", msg);
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Internal server error".to_string(),
                )
            }
        };

        let body = Json(ErrorResponse {
            error: error_message,
        });

        (status, body).into_response()
    }
}

pub struct TenantAuth(pub Uuid);

impl<S> FromRequestParts<S> for TenantAuth
where
    AppState: FromRef<S>,
    S: Send + Sync,
{
    type Rejection = AppError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let app_state = AppState::from_ref(state);
        let api_key = parts
            .headers
            .get("X-API-Key")
            .and_then(|h| h.to_str().ok())
            .ok_or(AppError::Unauthorized)?;

        let mut hasher = Sha256::new();
        hasher.update(api_key.as_bytes());
        let api_key_hash = hex::encode(hasher.finalize());

        let record = sqlx::query!(
            r#"
            SELECT id FROM tenants WHERE api_key_hash = $1
            "#,
            api_key_hash
        )
        .fetch_optional(&app_state.pool)
        .await
        .map_err(AppError::Database)?;

        match record {
            Some(row) => Ok(TenantAuth(row.id)),
            None => Err(AppError::Unauthorized),
        }
    }
}

pub struct ManagerAuth;

impl FromRequestParts<AppState> for ManagerAuth {
    type Rejection = AppError;

    async fn from_request_parts(
        parts: &mut Parts,
        _state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let auth_header = parts
            .headers
            .get("Authorization")
            .and_then(|h| h.to_str().ok())
            .unwrap_or("");

        let token = if auth_header.starts_with("Bearer ") {
            &auth_header[7..]
        } else {
            return Err(AppError::Unauthorized);
        };

        let expected_token = std::env::var("MANAGER_API_KEY")
            .unwrap_or_else(|_| "change_me_in_production_manager_token".to_string());

        if token == expected_token {
            Ok(ManagerAuth)
        } else {
            Err(AppError::Unauthorized)
        }
    }
}

pub async fn bootstrap_api(
    name: &str,
    port: u16,
    mut router: Router,
    openapi: Option<utoipa::openapi::OpenApi>,
) -> anyhow::Result<()> {
    dotenvy::dotenv().ok();

    let app_env = std::env::var("APP_ENV").unwrap_or_else(|_| "development".into());
    if app_env != "prod" && app_env != "production" {
        if let Some(doc) = openapi {
            router = router.merge(SwaggerUi::new("/swagger-ui").url("/api-docs/openapi.json", doc));
        }
    }

    router = router.layer(TraceLayer::new_for_http());

    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    let listener = tokio::net::TcpListener::bind(addr).await?;

    info!("Starting {} on {}", name, addr);
    if app_env != "prod" && app_env != "production" {
        info!("Swagger UI available at http://{}/swagger-ui", addr);
    }

    axum::serve(listener, router).await.unwrap();
    Ok(())
}

pub async fn create_app_state() -> anyhow::Result<AppState> {
    dotenvy::dotenv().ok();

    tracing_subscriber::fmt()
        .with_max_level(Level::INFO)
        .json()
        .flatten_event(true)
        .init();

    create_app_state_without_tracing().await
}

pub async fn create_app_state_without_tracing() -> anyhow::Result<AppState> {
    dotenvy::dotenv().ok();

    let db_url = std::env::var("DATABASE_URL").expect("DATABASE_URL must be set");
    let pool = rustody_db::init_db_pool(&db_url).await?;
    let vault = VaultClient::from_env();

    info!("Running database migrations");
    run_migrations(&pool)
        .await
        .context("Failed to run DB migrations")?;

    if std::env::var("RUN_FIXTURES").unwrap_or_default() == "true" {
        info!("Running database fixtures");
        run_fixtures(&pool)
            .await
            .context("Failed to run DB fixtures")?;
    }

    Ok(AppState { pool, vault })
}
