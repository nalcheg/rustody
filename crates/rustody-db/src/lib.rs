use sqlx::sqlite::{SqliteConnectOptions, SqlitePool, SqlitePoolOptions};
use std::str::FromStr;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum DbError {
    #[error("Database error: {0}")]
    Sqlx(#[from] sqlx::Error),
    #[error("Migration error: {0}")]
    Migrate(#[from] sqlx::migrate::MigrateError),
}

/// Initializes a connection pool to the SQLite database.
/// Automatically creates the database file if it does not exist.
pub async fn init_db_pool(db_url: &str) -> Result<SqlitePool, DbError> {
    let connection_options = SqliteConnectOptions::from_str(db_url)?
        .create_if_missing(true);

    let pool = SqlitePoolOptions::new()
        .connect_with(connection_options)
        .await?;
    Ok(pool)
}

/// Runs embedded database migrations.
pub async fn run_migrations(pool: &SqlitePool) -> Result<(), DbError> {
    sqlx::migrate!("./migrations")
        .run(pool)
        .await?;
    Ok(())
}

/// Checks if an address exists in the `tracked_addresses` table.
/// Comparison is case-insensitive, so addresses can be stored with original/checksummed case.
pub async fn is_address_tracked(pool: &SqlitePool, address: &str) -> Result<bool, DbError> {
    let address_lower = address.to_lowercase();
    
    // Case-insensitive lookup using LOWER(address) = ?
    let row: Option<(String,)> = sqlx::query_as("SELECT address FROM tracked_addresses WHERE LOWER(address) = ?")
        .bind(address_lower)
        .fetch_optional(pool)
        .await?;
        
    Ok(row.is_some())
}
