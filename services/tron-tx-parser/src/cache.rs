use dashmap::DashMap;
use serde::Deserialize;
use sqlx::{PgPool, Row};
use std::sync::Arc;
use std::time::Duration;
use tracing::{error, info, warn};
use uuid::Uuid;

pub type AddressCache = Arc<DashMap<String, Uuid>>;
pub type AssetMap = Arc<DashMap<String, AssetMetadata>>;

#[derive(Debug, Clone, Deserialize)]
struct AddressNotification {
    id: Uuid,
    network_id: String,
    address_hash: String,
}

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

pub async fn start_address_cache(pool: PgPool) -> anyhow::Result<AddressCache> {
    let cache: AddressCache = Arc::new(DashMap::new());
    load_tracked_addresses(&pool, &cache).await?;

    let listener_pool = pool.clone();
    let listener_cache = cache.clone();
    tokio::spawn(async move {
        loop {
            let mut listener = match sqlx::postgres::PgListener::connect_with(&listener_pool).await
            {
                Ok(l) => l,
                Err(e) => {
                    error!(error = %e, "Failed to connect PgListener for TRON addresses, retrying in 5s");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue;
                }
            };

            if let Err(e) = listener.listen("addresses_channel").await {
                error!(error = %e, "Failed to listen to addresses_channel, retrying in 5s");
                tokio::time::sleep(Duration::from_secs(5)).await;
                continue;
            }

            info!("Listening on addresses_channel for TRON addresses");

            loop {
                match listener.recv().await {
                    Ok(notification) => {
                        match serde_json::from_str::<AddressNotification>(notification.payload()) {
                            Ok(addr) => {
                                if addr.network_id == "tron" {
                                    listener_cache.insert(addr.address_hash.clone(), addr.id);
                                    info!(
                                        address = %addr.address_hash,
                                        address_id = %addr.id,
                                        "Updated TRON address cache via LISTEN/NOTIFY"
                                    );
                                }
                            }
                            Err(e) => {
                                warn!(
                                    payload = notification.payload(),
                                    error = %e,
                                    "Unparseable address notification payload"
                                );
                            }
                        }
                    }
                    Err(e) => {
                        error!(error = %e, "Error on addresses_channel, reconnecting");
                        tokio::time::sleep(Duration::from_secs(2)).await;
                        break;
                    }
                }
            }
        }
    });

    let refresh_pool = pool.clone();
    let refresh_cache = cache.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(60));
        loop {
            interval.tick().await;
            if let Err(e) = load_tracked_addresses(&refresh_pool, &refresh_cache).await {
                error!(error = %e, "Failed periodic refresh of TRON address cache");
            }
        }
    });

    Ok(cache)
}

async fn load_tracked_addresses(pool: &PgPool, cache: &AddressCache) -> anyhow::Result<()> {
    let rows = sqlx::query("SELECT id, address_hash FROM addresses WHERE network_id = 'tron'")
        .fetch_all(pool)
        .await?;

    let count = rows.len();
    for row in rows {
        let id: Uuid = row.get("id");
        let address: String = row.get("address_hash");
        cache.insert(address, id);
    }

    info!(count, "TRON address cache synchronized from database");
    Ok(())
}

pub async fn start_asset_cache(pool: PgPool, chain_id: String) -> anyhow::Result<AssetMap> {
    let assets: AssetMap = Arc::new(DashMap::new());

    let rows = sqlx::query(
        r#"
        SELECT id, chain_id, contract_address, symbol, decimals, (deleted_at IS NULL) as is_active
        FROM assets
        WHERE chain_id = $1 AND deleted_at IS NULL
        "#,
    )
    .bind(&chain_id)
    .fetch_all(&pool)
    .await?;

    for row in rows {
        let contract_address: Option<String> = row.get("contract_address");
        if let Some(addr) = contract_address {
            assets.insert(
                addr.clone(),
                AssetMetadata {
                    id: row.get("id"),
                    chain_id: row.get("chain_id"),
                    contract_address: Some(addr),
                    symbol: row.get("symbol"),
                    decimals: row.get("decimals"),
                    is_active: row.get("is_active"),
                },
            );
        }
    }

    info!(
        count = assets.len(),
        chain_id, "Loaded initial TRC-20 assets"
    );

    let listener_assets = assets.clone();
    tokio::spawn(async move {
        let mut listener = match sqlx::postgres::PgListener::connect_with(&pool).await {
            Ok(l) => l,
            Err(e) => {
                error!(error = %e, "Failed to connect PgListener for TRON assets");
                return;
            }
        };

        if let Err(e) = listener.listen("config_assets_channel").await {
            error!(error = %e, "Failed to listen to config_assets_channel");
            return;
        }

        info!("Listening on config_assets_channel for TRC-20 assets");

        loop {
            match listener.recv().await {
                Ok(notification) => {
                    match serde_json::from_str::<AssetMetadata>(notification.payload()) {
                        Ok(asset) => {
                            if asset.chain_id != chain_id {
                                continue;
                            }
                            if let Some(addr) = asset.contract_address.clone() {
                                if asset.is_active {
                                    info!(symbol = %asset.symbol, address = %addr, "TRC-20 asset added/updated");
                                    listener_assets.insert(addr, asset);
                                } else {
                                    info!(symbol = %asset.symbol, address = %addr, "TRC-20 asset removed");
                                    listener_assets.remove(&addr);
                                }
                            }
                        }
                        Err(e) => {
                            error!(
                                error = %e,
                                payload = notification.payload(),
                                "Failed to parse config_assets_channel payload"
                            );
                        }
                    }
                }
                Err(e) => {
                    error!(error = %e, "Error receiving config_assets_channel notification");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    });

    Ok(assets)
}
