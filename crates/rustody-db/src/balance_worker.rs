use sqlx::types::BigDecimal;
use sqlx::{PgPool, Row};
use tokio::sync::mpsc;
use tracing::{error, warn};
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct BalanceUpdate {
    pub address_id: Uuid,
    pub chain_id: String,
    pub asset_id: String,
    pub delta: BigDecimal,
}

pub fn spawn_balance_worker(pool: PgPool, buffer: usize) -> mpsc::Sender<BalanceUpdate> {
    let (tx, mut rx) = mpsc::channel::<BalanceUpdate>(buffer);

    tokio::spawn(async move {
        while let Some(update) = rx.recv().await {
            let res = sqlx::query(
                r#"
                INSERT INTO balances (id, address_id, chain_id, asset_id, balance, updated_at)
                VALUES ($1, $2, $3, $4, $5, NOW())
                ON CONFLICT (address_id, chain_id, asset_id)
                DO UPDATE SET balance = balances.balance + EXCLUDED.balance,
                              updated_at = NOW()
                RETURNING balance
                "#,
            )
            .bind(Uuid::new_v4())
            .bind(update.address_id)
            .bind(&update.chain_id)
            .bind(&update.asset_id)
            .bind(&update.delta)
            .fetch_one(&pool)
            .await;

            match res {
                Ok(row) => {
                    let new_balance: BigDecimal = row.get("balance");
                    if new_balance < BigDecimal::from(0) {
                        warn!(
                            address_id = %update.address_id,
                            chain_id = %update.chain_id,
                            asset_id = %update.asset_id,
                            delta = %update.delta,
                            balance = %new_balance,
                            "Balance went negative after update; check UTXO accounting"
                        );
                    }
                }
                Err(e) => {
                    error!(
                        address_id = %update.address_id,
                        chain_id = %update.chain_id,
                        asset_id = %update.asset_id,
                        delta = %update.delta,
                        error = %e,
                        "Failed to apply asynchronous balance update"
                    );
                }
            }
        }
    });

    tx
}
