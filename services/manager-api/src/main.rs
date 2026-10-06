use axum::Router;
use std::env;
use std::net::SocketAddr;
use tower_http::trace::TraceLayer;
use tracing::{info, Level};
use utoipa::{
    openapi::security::{HttpAuthScheme, HttpBuilder, SecurityScheme},
    Modify, OpenApi,
};
use utoipa_swagger_ui::SwaggerUi;
use rustody_core::VaultClient;
use rustody_db::init_db_pool;

mod tenants;

struct SecurityAddon;

impl Modify for SecurityAddon {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        if let Some(components) = openapi.components.as_mut() {
            components.add_security_scheme(
                "bearerAuth",
                SecurityScheme::Http(
                    HttpBuilder::new()
                        .scheme(HttpAuthScheme::Bearer)
                        .bearer_format("JWT")
                        .build(),
                ),
            )
        }
    }
}

#[derive(OpenApi)]
#[openapi(
    paths(tenants::create_tenant, tenants::create_tenant_key),
    components(schemas(
        tenants::CreateTenantRequest,
        tenants::CreateTenantResponse,
        tenants::CreateTenantKeyRequest,
        tenants::CreateTenantKeyResponse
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

    let state = tenants::AppState { pool, vault };
    let mut manager_router = Router::new().merge(tenants::router(state));

    let app_env = env::var("APP_ENV").unwrap_or_else(|_| "development".into());
    if app_env != "prod" && app_env != "production" {
        manager_router = manager_router
            .merge(SwaggerUi::new("/swagger-ui").url("/api-docs/openapi.json", ApiDoc::openapi()));
    }

    manager_router = manager_router.layer(TraceLayer::new_for_http());

    let manager_addr = SocketAddr::from(([0, 0, 0, 0], 8001));
    let listener = tokio::net::TcpListener::bind(manager_addr).await?;

    info!("Starting Manager API on {}", manager_addr);
    if app_env != "prod" && app_env != "production" {
        info!("Swagger UI available at http://{}/swagger-ui", manager_addr);
    }

    axum::serve(listener, manager_router).await.unwrap();

    Ok(())
}
