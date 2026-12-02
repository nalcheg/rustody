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
pub use models::{EgressTransaction, IngressTransaction};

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
