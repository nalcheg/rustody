use dashmap::DashMap;
use serde::Deserialize;
use sqlx::{PgPool, Row};
use std::sync::Arc;
use std::time::Duration;
use tracing::{error, info, warn};
use uuid::Uuid;

pub type AddressCache = Arc<DashMap<String, Uuid>>;

#[derive(Debug, Clone, Deserialize)]
pub struct AddressNotification {
    pub id: Uuid,
    pub network_id: String,
    pub address_hash: String,
}

pub async fn start_address_cache(pool: PgPool, network_id: String) -> anyhow::Result<AddressCache> {
    let cache: AddressCache = Arc::new(DashMap::new());

    load_tracked_addresses(&pool, &network_id, &cache).await?;

    let listener_pool = pool.clone();
    let listener_network_id = network_id.clone();
    let listener_cache = cache.clone();

    tokio::spawn(async move {
        loop {
            let mut listener = match sqlx::postgres::PgListener::connect_with(&listener_pool).await
            {
                Ok(l) => l,
                Err(e) => {
                    error!(error = %e, "Failed to connect PgListener for address cache, retrying in 5s");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue;
                }
            };

            if let Err(e) = listener.listen("addresses_channel").await {
                error!(error = %e, "Failed to listen to addresses_channel, retrying in 5s");
                tokio::time::sleep(Duration::from_secs(5)).await;
                continue;
            }

            info!(
                channel = "addresses_channel",
                "Listening for database address notifications"
            );

            loop {
                match listener.recv().await {
                    Ok(notification) => {
                        let payload_str = notification.payload();
                        if let Ok(addr_obj) =
                            serde_json::from_str::<AddressNotification>(payload_str)
                        {
                            if addr_obj.network_id == listener_network_id {
                                insert_address_into_cache(
                                    &listener_cache,
                                    &addr_obj.address_hash,
                                    addr_obj.id,
                                );
                                info!(
                                    address = %addr_obj.address_hash,
                                    address_id = %addr_obj.id,
                                    network_id = %addr_obj.network_id,
                                    "Dynamically updated address cache via LISTEN/NOTIFY"
                                );
                            }
                        } else {
                            warn!(
                                payload = payload_str,
                                "Received unparseable address notification payload"
                            );
                        }
                    }
                    Err(e) => {
                        error!(error = %e, "Error receiving notification on addresses_channel, reconnecting");
                        tokio::time::sleep(Duration::from_secs(2)).await;
                        break;
                    }
                }
            }
        }
    });

    let refresh_pool = pool.clone();
    let refresh_network_id = network_id.clone();
    let refresh_cache = cache.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(60));
        loop {
            interval.tick().await;
            if let Err(e) =
                load_tracked_addresses(&refresh_pool, &refresh_network_id, &refresh_cache).await
            {
                error!(error = %e, "Failed periodic refresh of address cache");
            }
        }
    });

    Ok(cache)
}

async fn load_tracked_addresses(
    pool: &PgPool,
    network_id: &str,
    cache: &AddressCache,
) -> anyhow::Result<()> {
    let rows = sqlx::query("SELECT id, address_hash FROM addresses WHERE network_id = $1")
        .bind(network_id)
        .fetch_all(pool)
        .await?;

    let count = rows.len();
    for row in rows {
        let id: Uuid = row.get("id");
        let address: String = row.get("address_hash");
        insert_address_into_cache(cache, &address, id);
    }

    info!(
        count,
        network_id, "Tracked address cache synchronized from database"
    );
    Ok(())
}

pub fn is_bech32_address(addr: &str) -> bool {
    const BECH32_PREFIXES: &[&str] = &["bc1", "tb1", "bcrt1", "ltc1", "tltc1", "rltc1"];
    let lower = addr.to_ascii_lowercase();
    BECH32_PREFIXES
        .iter()
        .any(|prefix| lower.starts_with(prefix))
}

fn insert_address_into_cache(cache: &AddressCache, address: &str, id: Uuid) {
    cache.insert(address.to_string(), id);
    if is_bech32_address(address) {
        cache.insert(address.to_lowercase(), id);
    }
}
