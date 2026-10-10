use dashmap::DashMap;
use serde::Deserialize;
use sqlx::{Pool, Postgres, Row};
use std::sync::Arc;
use tracing::{error, info};

#[derive(Debug, Clone, Deserialize)]
pub struct AssetMetadata {
    pub id: String,
    pub chain_id: String,
    pub contract_address: Option<String>,
    pub symbol: String,
    #[allow(dead_code)]
    pub decimals: i32,
    #[serde(default)]
    pub is_active: bool,
}

pub type AssetMap = Arc<DashMap<String, AssetMetadata>>;

pub async fn start_asset_listener(
    pool: Pool<Postgres>,
    chain_id: String,
    assets: AssetMap,
) -> anyhow::Result<()> {
    let rows = sqlx::query(
        r#"
        SELECT id, chain_id, contract_address, symbol, decimals, (deleted_at IS NULL) as is_active
        FROM assets
        WHERE chain_id = $1 AND deleted_at IS NULL
        "#,
    )
    .bind(chain_id.clone())
    .fetch_all(&pool)
    .await?;

    for row in rows {
        let contract_address: Option<String> = row.get("contract_address");
        if let Some(addr) = contract_address {
            let address_lower = addr.to_lowercase();
            assets.insert(
                address_lower.clone(),
                AssetMetadata {
                    id: row.get("id"),
                    chain_id: row.get("chain_id"),
                    contract_address: Some(address_lower),
                    symbol: row.get("symbol"),
                    decimals: row.get("decimals"),
                    is_active: row.get("is_active"),
                },
            );
        }
    }

    info!(count = assets.len(), chain_id, "Loaded initial assets");

    tokio::spawn(async move {
        let mut listener = match sqlx::postgres::PgListener::connect_with(&pool).await {
            Ok(l) => l,
            Err(e) => {
                error!(error = %e, "Failed to connect PgListener");
                return;
            }
        };

        if let Err(e) = listener.listen("config_assets_channel").await {
            error!(error = %e, "Failed to listen to config_assets_channel");
            return;
        }

        info!("Listening for config_assets_channel notifications");

        loop {
            match listener.recv().await {
                Ok(notification) => {
                    match serde_json::from_str::<AssetMetadata>(notification.payload()) {
                        Ok(asset) => {
                            if asset.chain_id != chain_id {
                                continue;
                            }
                            if let Some(addr) = &asset.contract_address {
                                let address_lower = addr.to_lowercase();
                                if asset.is_active {
                                    info!(symbol = %asset.symbol, address = address_lower, "Asset added/updated");
                                    assets.insert(address_lower, asset);
                                } else {
                                    info!(symbol = %asset.symbol, address = address_lower, "Asset removed");
                                    assets.remove(&address_lower);
                                }
                            }
                        }
                        Err(e) => {
                            error!(error = %e, payload = notification.payload(), "Failed to parse asset notification");
                        }
                    }
                }
                Err(e) => {
                    error!(error = %e, "Error receiving notification, reconnecting...");
                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                }
            }
        }
    });

    Ok(())
}
