//! Watch for config reload signals via NATS.
//!
//! When the Go provisioner creates/deletes a CNPG cluster, it publishes
//! a message to `pgdog.config.reload`. This watcher subscribes and triggers
//! a config reload from the platform-db.
//!
//! Activated by setting `PGDOG_NATS_URL` env var (e.g. `nats://nats:4222`).

use futures::StreamExt;
use tracing::{error, info, warn};

const SUBJECT: &str = "pgdog.config.reload";

/// Start the NATS watcher. Runs forever, reconnects automatically.
pub async fn watch(nats_url: &str) {
    info!("connecting to NATS at {} for config reload", nats_url);

    let client = match connect_with_retry(nats_url).await {
        Some(c) => c,
        None => {
            error!("failed to connect to NATS after retries, config watcher disabled");
            return;
        }
    };

    let mut subscriber = match client.subscribe(SUBJECT).await {
        Ok(s) => {
            info!("subscribed to NATS subject '{}'", SUBJECT);
            s
        }
        Err(e) => {
            error!("failed to subscribe to '{}': {}", SUBJECT, e);
            return;
        }
    };

    while let Some(msg) = subscriber.next().await {
        let payload = std::str::from_utf8(&msg.payload).unwrap_or("(binary)");
        info!("received NATS reload signal: {}", payload);

        // Reload config from Postgres (async) then rebuild pools (sync)
        if let Some(db_url) = crate::config::postgres_config_url() {
            match crate::config::from_postgres(&db_url).await {
                Ok(_) => {
                    match crate::backend::databases::reload_from_existing() {
                        Ok(_) => info!("config reloaded successfully via NATS"),
                        Err(e) => error!("pool rebuild failed: {}", e),
                    }
                }
                Err(e) => error!("postgres config reload failed: {}", e),
            }
        } else {
            match crate::backend::databases::reload() {
                Ok(_) => info!("config reloaded successfully via NATS"),
                Err(e) => error!("config reload failed: {}", e),
            }
        }
    }

    warn!("NATS subscription ended, config watcher stopped");
}

async fn connect_with_retry(nats_url: &str) -> Option<async_nats::Client> {
    for attempt in 1..=10 {
        match async_nats::ConnectOptions::new()
            .require_tls(false)
            .connect(nats_url)
            .await
        {
            Ok(client) => {
                info!("connected to NATS (attempt {})", attempt);
                return Some(client);
            }
            Err(e) => {
                warn!("NATS connect attempt {}/10 failed: {}", attempt, e);
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            }
        }
    }
    None
}
