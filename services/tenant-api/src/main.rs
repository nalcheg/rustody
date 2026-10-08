use axum::Router;
use rustody_api_utils::{bootstrap_api, create_app_state};
use utoipa::{
    openapi::security::{ApiKey, ApiKeyValue, SecurityScheme},
    Modify, OpenApi,
};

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
        rustody_api_utils::ErrorResponse
    )),
    modifiers(&SecurityAddon)
)]
struct ApiDoc;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let state = create_app_state().await?;
    let tenant_router = Router::new().merge(api::router(state));

    bootstrap_api("Tenant API", 8000, tenant_router, Some(ApiDoc::openapi())).await
}
