//! Load PgDog configuration from a PostgreSQL database instead of TOML files.
//!
//! Tables: `pgdog_databases` and `pgdog_users` in the configured database.
//! Activated by setting `PGDOG_CONFIG_DATABASE_URL` env var.

use tokio_postgres::{NoTls, Client};
use tracing::{error, info};

use crate::core::{Config, ConfigAndUsers};
use crate::database::{Database, Role};
use crate::error::Error;
use crate::users::{User, Users};

use std::path::PathBuf;

/// Load configuration from a PostgreSQL database.
///
/// Reads `pgdog_databases` and `pgdog_users` tables and builds
/// a `ConfigAndUsers` struct identical to what TOML loading produces.
pub async fn from_postgres(database_url: &str) -> Result<ConfigAndUsers, Error> {
    // Retry connection up to 10 times (DNS may not be ready on pod startup)
    let client = {
        let mut last_err = None;
        let mut client_opt = None;
        for attempt in 1..=10 {
            match tokio_postgres::connect(database_url, NoTls).await {
                Ok((client, connection)) => {
                    tokio::spawn(async move {
                        if let Err(e) = connection.await {
                            error!("pgdog config db connection error: {}", e);
                        }
                    });
                    client_opt = Some(client);
                    break;
                }
                Err(e) => {
                    info!("config db connect attempt {}/10 failed: {}", attempt, e);
                    last_err = Some(e);
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                }
            }
        }
        match client_opt {
            Some(c) => c,
            None => {
                return Err(Error::ParseError(format!(
                    "postgres connect failed after 10 attempts: {}",
                    last_err.map(|e| e.to_string()).unwrap_or_default()
                )));
            }
        }
    };

    let databases = load_databases(&client).await?;
    let users = load_users(&client).await?;

    info!(
        "loaded {} databases and {} users from postgres config",
        databases.len(),
        users.len()
    );

    let mut config = ConfigAndUsers {
        config: Config {
            databases,
            ..Config::default()
        },
        users: Users {
            users,
            ..Users::default()
        },
        config_path: PathBuf::from("postgres://config"),
        users_path: PathBuf::from("postgres://config"),
    };

    // Apply general settings from env if present
    apply_general_from_env(&mut config);

    Ok(config)
}

async fn load_databases(client: &Client) -> Result<Vec<Database>, Error> {
    let rows = client
        .query(
            "SELECT name, host, port, database_name, role, shard, pool_size, read_only
             FROM pgdog_databases WHERE active = TRUE
             ORDER BY name, shard, role",
            &[],
        )
        .await
        .map_err(|e| Error::ParseError(format!("query pgdog_databases: {}", e)))?;

    let databases = rows
        .iter()
        .map(|row| {
            let role_str: String = row.get("role");
            let role = match role_str.as_str() {
                "primary" => Role::Primary,
                "replica" => Role::Replica,
                _ => Role::Auto,
            };

            Database {
                name: row.get("name"),
                host: row.get("host"),
                port: row.get::<_, i32>("port") as u16,
                database_name: row.get("database_name"),
                role,
                shard: row.get::<_, i32>("shard") as usize,
                pool_size: row
                    .get::<_, Option<i32>>("pool_size")
                    .map(|v| v as usize),
                read_only: row.get("read_only"),
                ..Default::default()
            }
        })
        .collect();

    Ok(databases)
}

async fn load_users(client: &Client) -> Result<Vec<User>, Error> {
    let rows = client
        .query(
            "SELECT name, database, password, pool_size
             FROM pgdog_users WHERE active = TRUE
             ORDER BY name, database",
            &[],
        )
        .await
        .map_err(|e| Error::ParseError(format!("query pgdog_users: {}", e)))?;

    let users = rows
        .iter()
        .map(|row| User {
            name: row.get("name"),
            database: row.get("database"),
            password: Some(row.get::<_, String>("password")),
            pool_size: row
                .get::<_, Option<i32>>("pool_size")
                .map(|v| v as usize),
            ..Default::default()
        })
        .collect();

    Ok(users)
}

/// Apply general settings from environment variables.
/// These override defaults when using DB-backed config.
fn apply_general_from_env(config: &mut ConfigAndUsers) {
    if let Ok(v) = std::env::var("PGDOG_POOL_SIZE") {
        if let Ok(n) = v.parse() {
            config.config.general.default_pool_size = n;
        }
    }
    if let Ok(v) = std::env::var("PGDOG_POOLER_MODE") {
        if v == "session" {
            config.config.general.pooler_mode = crate::pooling::PoolerMode::Session;
        }
    }
}
