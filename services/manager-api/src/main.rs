use axum::Router;
use rustody_api_utils::{bootstrap_api, create_app_state};
use utoipa::{
    openapi::security::{HttpAuthScheme, HttpBuilder, SecurityScheme},
    Modify, OpenApi,
};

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
        tenants::CreateTenantKeyResponse,
        rustody_api_utils::ErrorResponse
    )),
    modifiers(&SecurityAddon)
)]
struct ApiDoc;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let state = create_app_state().await?;
    let manager_router = Router::new().merge(tenants::router(state));

    bootstrap_api("Manager API", 8001, manager_router, Some(ApiDoc::openapi())).await
}
