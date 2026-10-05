use anyhow::Result;

/// Entrypoint for the API Gateway service.
/// Exposes REST/gRPC endpoints for clients.
#[tokio::main]
async fn main() -> Result<()> {
    println!("Starting api-gateway service...");
    // Setup axum router and start server
    Ok(())
}
