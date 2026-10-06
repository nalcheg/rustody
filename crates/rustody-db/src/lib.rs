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
    sqlx::migrate!("./migrations")
        .run(pool)
        .await?;
    Ok(())
}

/// Запускает фикстуры (обычно только для dev/test окружения)
pub async fn run_fixtures(pool: &PgPool) -> Result<(), DbError> {
    // Выполняем SQL напрямую, не занося его в таблицу истории миграций
    let sql = include_str!("../fixtures/01_initial_data.sql");
    use sqlx::Executor;
    pool.execute(sql).await?;
    Ok(())
}

pub async fn is_address_tracked(pool: &PgPool, address_hash: &str) -> Result<bool, DbError> {
    let address_lower = address_hash.to_lowercase();
    
    let row: Option<(String,)> = sqlx::query_as("SELECT address_hash FROM addresses WHERE LOWER(address_hash) = $1")
        .bind(address_lower)
        .fetch_optional(pool)
        .await?;
        
    Ok(row.is_some())
}

pub async fn get_tracked_addresses_by_network(
    pool: &PgPool,
    network_id: &str,
) -> Result<std::collections::HashSet<String>, DbError> {
    let rows: Vec<(String,)> = sqlx::query_as(
        "SELECT LOWER(address_hash) FROM addresses WHERE network_id = $1",
    )
    .bind(network_id)
    .fetch_all(pool)
    .await?;

    Ok(rows.into_iter().map(|(addr,)| addr).collect())
}
