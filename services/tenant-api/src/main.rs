use axum::Router;
use rustody_api_utils::{bootstrap_api, create_app_state};
use utoipa::{
    openapi::security::{ApiKey, ApiKeyValue, SecurityScheme},
    Modify, OpenApi,
};

mod api;
mod cache;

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
    paths(api::create_address, api::create_tx),
    components(schemas(
        api::CreateAddressRequest,
        api::CreateAddressResponse,
        api::CreateTxRequest,
        api::CreateTxResponse,
        rustody_api_utils::ErrorResponse
    )),
    modifiers(&SecurityAddon)
)]
struct ApiDoc;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    let base_state = create_app_state().await?;

    let cache = cache::SystemCache::init(&base_state.pool).await?;

    let nats_url =
        std::env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".to_string());
    let nats_client = async_nats::connect(&nats_url).await?;
    let jetstream = async_nats::jetstream::new(nats_client.clone());

    let tenant_state = api::TenantAppState {
        base: base_state,
        cache,
        nats: nats_client,
        jetstream,
    };

    let tenant_router = Router::new().merge(api::router(tenant_state));

    bootstrap_api("Tenant API", 8000, tenant_router, Some(ApiDoc::openapi())).await
}
