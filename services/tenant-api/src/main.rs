use axum::Router;
use rustody_core::VaultClient;
use rustody_db::init_db_pool;
use std::env;
use std::net::SocketAddr;
use tower_http::trace::TraceLayer;
use tracing::{info, Level};
use utoipa::{
    openapi::security::{ApiKey, ApiKeyValue, SecurityScheme},
    Modify, OpenApi,
};
use utoipa_swagger_ui::SwaggerUi;

mod api;

struct SecurityAddon;

impl Modify for SecurityAddon {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        if let Some(components) = openapi.components.as_mut() {
            components.add_security_scheme(
                "apiKeyAuth",
                SecurityScheme::ApiKey(ApiKey::Header(ApiKeyValue::new("X-API-Key"))),
            )
        }
    }
}

#[derive(OpenApi)]
#[openapi(
    paths(api::create_address),
    components(schemas(
        api::CreateAddressRequest,
        api::CreateAddressResponse,
        api::ErrorResponse
    )),
    modifiers(&SecurityAddon)
)]
struct ApiDoc;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();

    tracing_subscriber::fmt()
        .with_max_level(Level::INFO)
        .json()
        .flatten_event(true)
        .init();

    let db_url = env::var("DATABASE_URL").expect("DATABASE_URL must be set");
    let pool = init_db_pool(&db_url).await?;
    let vault = VaultClient::from_env();

    let state = api::AppState { pool, vault };
    let mut tenant_router = Router::new().merge(api::router(state));

    let app_env = env::var("APP_ENV").unwrap_or_else(|_| "development".into());
    if app_env != "prod" && app_env != "production" {
        tenant_router = tenant_router
            .merge(SwaggerUi::new("/swagger-ui").url("/api-docs/openapi.json", ApiDoc::openapi()));
    }

    tenant_router = tenant_router.layer(TraceLayer::new_for_http());

    let tenant_addr = SocketAddr::from(([0, 0, 0, 0], 8000));
    let listener = tokio::net::TcpListener::bind(tenant_addr).await?;

    info!("Starting Tenant API on {}", tenant_addr);
    if app_env != "prod" && app_env != "production" {
        info!("Swagger UI available at http://{}/swagger-ui", tenant_addr);
    }

    axum::serve(listener, tenant_router).await.unwrap();

    Ok(())
}
