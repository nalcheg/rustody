use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use std::str::FromStr;
use thiserror::Error;

pub mod models;

#[derive(Debug, Error)]
pub enum DbError {
    #[error("Database error: {0}")]
    Sqlx(#[from] sqlx::Error),
    #[error("Migration error: {0}")]
    Migrate(#[from] sqlx::migrate::MigrateError),
}

pub async fn init_db_pool(db_url: &str) -> Result<PgPool, DbError> {
    let connection_options = PgConnectOptions::from_str(db_url)?;

    let pool = PgPoolOptions::new()
        .connect_with(connection_options)
        .await?;
    Ok(pool)
}

pub async fn run_migrations(pool: &PgPool) -> Result<(), DbError> {
    sqlx::migrate!("./migrations").run(pool).await?;
    Ok(())
}

pub async fn run_fixtures(pool: &PgPool) -> Result<(), DbError> {
    let sql = include_str!("../fixtures/01_initial_data.sql");
    use sqlx::Executor;
    pool.execute(sql).await?;
    Ok(())
}

pub async fn is_address_tracked(pool: &PgPool, address_hash: &str) -> Result<bool, DbError> {
    let address_lower = address_hash.to_lowercase();

    let row: Option<(String,)> =
        sqlx::query_as("SELECT address_hash FROM addresses WHERE LOWER(address_hash) = $1")
            .bind(address_lower)
            .fetch_optional(pool)
            .await?;

    Ok(row.is_some())
}

pub async fn get_tracked_addresses_by_network(
    pool: &PgPool,
    network_id: &str,
) -> Result<std::collections::HashSet<String>, DbError> {
    let rows: Vec<(String,)> =
        sqlx::query_as("SELECT LOWER(address_hash) FROM addresses WHERE network_id = $1")
            .bind(network_id)
            .fetch_all(pool)
            .await?;

    Ok(rows.into_iter().map(|(addr,)| addr).collect())
}

pub async fn get_tracked_addresses_map_by_network(
    pool: &PgPool,
    network_id: &str,
) -> Result<std::collections::HashMap<String, uuid::Uuid>, DbError> {
    let rows: Vec<(String, uuid::Uuid)> =
        sqlx::query_as("SELECT LOWER(address_hash), id FROM addresses WHERE network_id = $1")
            .bind(network_id)
            .fetch_all(pool)
            .await?;

    Ok(rows.into_iter().collect())
}

pub async fn get_tracked_addresses_map_exact_by_network(
    pool: &PgPool,
    network_id: &str,
) -> Result<std::collections::HashMap<String, uuid::Uuid>, DbError> {
    let rows: Vec<(String, uuid::Uuid)> =
        sqlx::query_as("SELECT address_hash, id FROM addresses WHERE network_id = $1")
            .bind(network_id)
            .fetch_all(pool)
            .await?;

    Ok(rows.into_iter().collect())
}
pub use models::{EgressTransaction, IngressTransaction, Utxo};

pub async fn insert_ingress_transaction<'a, E>(
    executor: E,
    tx: IngressTransaction,
) -> Result<(), sqlx::Error>
where
    E: sqlx::Executor<'a, Database = sqlx::Postgres>,
{
    sqlx::query(
        r#"
        INSERT INTO ingress_transactions (
            id, chain_id, address_id, tx_hash, amount, asset_id, block_number, status, created_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8::transaction_status, $9)
        ON CONFLICT (chain_id, tx_hash, address_id, asset_id) DO NOTHING
        "#,
    )
    .bind(tx.id)
    .bind(tx.chain_id)
    .bind(tx.address_id)
    .bind(tx.tx_hash)
    .bind(tx.amount)
    .bind(tx.asset_id)
    .bind(tx.block_number)
    .bind(tx.status)
    .bind(tx.created_at)
    .execute(executor)
    .await?;

    Ok(())
}

pub async fn insert_utxo<'a, E>(executor: E, utxo: Utxo) -> Result<(), sqlx::Error>
where
    E: sqlx::Executor<'a, Database = sqlx::Postgres>,
{
    sqlx::query(
        r#"
        INSERT INTO utxos (
            id, chain_id, address_id, tx_hash, vout, amount, script_pubkey,
            block_number, status, locked_by_tx_id, spent_tx_hash, created_at, updated_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::utxo_status, $10, $11, $12, $13)
        ON CONFLICT (chain_id, tx_hash, vout) DO NOTHING
        "#,
    )
    .bind(utxo.id)
    .bind(utxo.chain_id)
    .bind(utxo.address_id)
    .bind(utxo.tx_hash)
    .bind(utxo.vout)
    .bind(utxo.amount)
    .bind(utxo.script_pubkey)
    .bind(utxo.block_number)
    .bind(utxo.status)
    .bind(utxo.locked_by_tx_id)
    .bind(utxo.spent_tx_hash)
    .bind(utxo.created_at)
    .bind(utxo.updated_at)
    .execute(executor)
    .await?;

    Ok(())
}

pub async fn get_pending_utxos_for_finalization(
    pool: &PgPool,
    chain_id: &str,
    best_height: i64,
    min_confirmations: i64,
) -> Result<Vec<Utxo>, sqlx::Error> {
    sqlx::query_as::<_, Utxo>(
        r#"
        SELECT id, chain_id, address_id, tx_hash, vout, amount, script_pubkey,
               block_number, status::text AS status, locked_by_tx_id, spent_tx_hash,
               created_at, updated_at
        FROM utxos
        WHERE chain_id = $1
          AND status = 'PENDING'::utxo_status
          AND (block_number IS NULL OR ($2 - block_number + 1) >= $3)
        ORDER BY block_number ASC NULLS LAST, created_at ASC
        "#,
    )
    .bind(chain_id)
    .bind(best_height)
    .bind(min_confirmations)
    .fetch_all(pool)
    .await
}

pub async fn confirm_utxo_and_credit_balance(
    pool: &PgPool,
    utxo: &Utxo,
    asset_id: &str,
) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;

    let updated = sqlx::query(
        r#"
        UPDATE utxos
        SET status = 'AVAILABLE'::utxo_status, updated_at = NOW()
        WHERE id = $1 AND status = 'PENDING'::utxo_status
        "#,
    )
    .bind(utxo.id)
    .execute(&mut *tx)
    .await?;

    if updated.rows_affected() != 1 {
        tx.rollback().await?;
        return Ok(false);
    }

    sqlx::query(
        r#"
        UPDATE ingress_transactions
        SET status = 'CONFIRMED'::transaction_status
        WHERE chain_id = $1 AND tx_hash = $2 AND address_id = $3 AND asset_id = $4
          AND status = 'PENDING'::transaction_status
        "#,
    )
    .bind(&utxo.chain_id)
    .bind(&utxo.tx_hash)
    .bind(utxo.address_id)
    .bind(asset_id)
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        r#"
        INSERT INTO balances (id, address_id, chain_id, asset_id, balance, updated_at)
        VALUES ($1, $2, $3, $4, $5, NOW())
        ON CONFLICT (address_id, chain_id, asset_id)
        DO UPDATE SET balance = balances.balance + EXCLUDED.balance,
                      updated_at = NOW()
        "#,
    )
    .bind(uuid::Uuid::new_v4())
    .bind(utxo.address_id)
    .bind(&utxo.chain_id)
    .bind(asset_id)
    .bind(&utxo.amount)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(true)
}

async fn transition_pending_utxo_and_ingress(
    pool: &PgPool,
    utxo: &Utxo,
    asset_id: &str,
    utxo_status: &str,
    ingress_status: &str,
) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;

    let updated = sqlx::query(
        r#"
        UPDATE utxos
        SET status = $2::utxo_status, updated_at = NOW()
        WHERE id = $1 AND status = 'PENDING'::utxo_status
        "#,
    )
    .bind(utxo.id)
    .bind(utxo_status)
    .execute(&mut *tx)
    .await?;

    if updated.rows_affected() != 1 {
        tx.rollback().await?;
        return Ok(false);
    }

    sqlx::query(
        r#"
        UPDATE ingress_transactions
        SET status = $5::transaction_status
        WHERE chain_id = $1 AND tx_hash = $2 AND address_id = $3 AND asset_id = $4
          AND status = 'PENDING'::transaction_status
        "#,
    )
    .bind(&utxo.chain_id)
    .bind(&utxo.tx_hash)
    .bind(utxo.address_id)
    .bind(asset_id)
    .bind(ingress_status)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(true)
}

pub async fn mark_utxo_spent(
    pool: &PgPool,
    utxo: &Utxo,
    asset_id: &str,
) -> Result<bool, sqlx::Error> {
    transition_pending_utxo_and_ingress(pool, utxo, asset_id, "SPENT", "CONFIRMED").await
}

pub async fn mark_utxo_dropped(
    pool: &PgPool,
    utxo: &Utxo,
    asset_id: &str,
) -> Result<bool, sqlx::Error> {
    transition_pending_utxo_and_ingress(pool, utxo, asset_id, "DROPPED", "DROPPED").await
}
