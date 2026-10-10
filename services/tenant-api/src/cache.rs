use dashmap::DashMap;
use serde::Deserialize;
use sqlx::{PgPool, Row};
use std::sync::Arc;
use tracing::{error, info};

#[derive(Debug, Clone)]
pub struct CachedNetwork {
    pub id: String,
    pub name: String,
}

#[derive(Debug, Clone)]
pub struct CachedChain {
    pub id: String,
    pub network_id: String,
    pub name: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CachedAsset {
    pub id: String,
    pub chain_id: String,
    pub contract_address: Option<String>,
    pub symbol: String,
    pub decimals: i32,
    #[serde(default)]
    pub is_active: bool,
}

#[derive(Clone)]
pub struct SystemCache {
    pub networks: Arc<DashMap<String, CachedNetwork>>,
    pub chains: Arc<DashMap<String, CachedChain>>,
    pub assets: Arc<DashMap<(String, String), CachedAsset>>,
}

impl SystemCache {
    pub async fn init(pool: &PgPool) -> anyhow::Result<Self> {
        let networks_map = Arc::new(DashMap::new());
        let chains_map = Arc::new(DashMap::new());
        let assets_map = Arc::new(DashMap::new());

        let network_rows = sqlx::query("SELECT id, name FROM networks")
            .fetch_all(pool)
            .await?;
        for row in network_rows {
            let id: String = row.get("id");
            let name: String = row.get("name");
            networks_map.insert(id.clone(), CachedNetwork { id, name });
        }

        let chain_rows = sqlx::query("SELECT id, network_id, name FROM chains")
            .fetch_all(pool)
            .await?;
        for row in chain_rows {
            let id: String = row.get("id");
            let network_id: String = row.get("network_id");
            let name: String = row.get("name");
            chains_map.insert(
                id.clone(),
                CachedChain {
                    id,
                    network_id,
                    name,
                },
            );
        }

        let asset_rows = sqlx::query(
            r#"
            SELECT id, chain_id, contract_address, symbol, decimals, (deleted_at IS NULL) as is_active
            FROM assets
            WHERE deleted_at IS NULL
            "#,
        )
        .fetch_all(pool)
        .await?;

        for row in asset_rows {
            let id: String = row.get("id");
            let chain_id: String = row.get("chain_id");
            let contract_address: Option<String> = row.get("contract_address");
            let symbol: String = row.get("symbol");
            let decimals: i32 = row.get("decimals");
            let is_active: bool = row.get("is_active");

            assets_map.insert(
                (chain_id.clone(), id.clone()),
                CachedAsset {
                    id,
                    chain_id,
                    contract_address,
                    symbol,
                    decimals,
                    is_active,
                },
            );
        }

        info!(
            networks = networks_map.len(),
            chains = chains_map.len(),
            assets = assets_map.len(),
            "SystemCache initialized from database"
        );

        let cache = Self {
            networks: networks_map,
            chains: chains_map,
            assets: assets_map,
        };

        cache.start_listener(pool.clone());

        Ok(cache)
    }

    fn start_listener(&self, pool: PgPool) {
        let assets = self.assets.clone();
        tokio::spawn(async move {
            let mut listener = match sqlx::postgres::PgListener::connect_with(&pool).await {
                Ok(l) => l,
                Err(e) => {
                    error!(error = %e, "Failed to connect PgListener for SystemCache");
                    return;
                }
            };

            if let Err(e) = listener.listen("config_assets_channel").await {
                error!(error = %e, "Failed to listen to config_assets_channel");
                return;
            }

            info!("SystemCache listening on config_assets_channel");

            loop {
                match listener.recv().await {
                    Ok(notification) => {
                        match serde_json::from_str::<CachedAsset>(notification.payload()) {
                            Ok(asset) => {
                                let key = (asset.chain_id.clone(), asset.id.clone());
                                if asset.is_active {
                                    info!(
                                        chain_id = %asset.chain_id,
                                        asset_id = %asset.id,
                                        symbol = %asset.symbol,
                                        "Cache updated asset"
                                    );
                                    assets.insert(key, asset);
                                } else {
                                    info!(
                                        chain_id = %asset.chain_id,
                                        asset_id = %asset.id,
                                        "Cache removed asset"
                                    );
                                    assets.remove(&key);
                                }
                            }
                            Err(e) => {
                                error!(
                                    error = %e,
                                    payload = notification.payload(),
                                    "Failed to deserialize config_assets_channel payload"
                                );
                            }
                        }
                    }
                    Err(e) => {
                        error!(error = %e, "Error receiving notification on SystemCache, reconnecting...");
                        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                    }
                }
            }
        });
    }

    pub fn get_chain(&self, chain_id: &str) -> Option<CachedChain> {
        self.chains.get(chain_id).map(|c| c.clone())
    }

    pub fn get_asset(&self, chain_id: &str, asset_id: &str) -> Option<CachedAsset> {
        self.assets
            .get(&(chain_id.to_string(), asset_id.to_string()))
            .map(|a| a.clone())
    }
}
