use crate::protocol::PiCommand;
use crate::serial_io::SerialBridge;
use reqwest::Client;
use serde::Deserialize;
use sqlx::SqlitePool;
use std::time::Duration;
use tracing::warn;

#[derive(Deserialize)]
struct RemoteConfigResp {
    config_version: i64,
    paybill: Option<String>,
    till: Option<String>,
    account_prefix: Option<String>,
}

pub fn spawn_cloud_sync(db: SqlitePool, serial: SerialBridge) {
    tokio::spawn(async move {
        let client = Client::builder().timeout(Duration::from_secs(10)).build().unwrap();
        loop {
            tokio::time::sleep(Duration::from_secs(15)).await;

            let cfg: Option<(String, String, String, String, String, String, i64)> = sqlx::query_as(
                "SELECT machine_id, cloud_url, cloud_api_key, paybill, till, account_prefix, config_version FROM machine_config WHERE id = 1",
            )
            .fetch_optional(&db)
            .await
            .ok()
            .flatten();

            let Some((machine_id, cloud_url, api_key, paybill, till, prefix, version)) = cfg else {
                continue;
            };

            // 1. Flush outbox
            if let Ok(rows) = sqlx::query_as::<_, (i64, String, String)>(
                "SELECT id, event_type, payload_json FROM outbox WHERE synced = 0 ORDER BY id ASC LIMIT 50",
            )
            .fetch_all(&db)
            .await
            {
                for (id, event_type, payload_json) in rows {
                    let body = serde_json::json!({
                        "machine_id": machine_id,
                        "event_type": event_type,
                        "payload": serde_json::from_str::<serde_json::Value>(&payload_json).unwrap_or_default(),
                    });

                    let res = client
                        .post(format!("{}/api/v1/telemetry/ingest", cloud_url.trim_end_matches('/')))
                        .bearer_auth(&api_key)
                        .json(&body)
                        .send()
                        .await;

                    match res {
                        Ok(r) if r.status().is_success() => {
                            let _ = sqlx::query("UPDATE outbox SET synced = 1 WHERE id = ?1")
                                .bind(id)
                                .execute(&db)
                                .await;
                        }
                        _ => {
                            let _ = sqlx::query("UPDATE outbox SET attempts = attempts + 1 WHERE id = ?1")
                                .bind(id)
                                .execute(&db)
                                .await;
                            warn!("Cloud sync offline/failed; keeping outbox events local");
                            break;
                        }
                    }
                }
            }

            // 2. Pull remote config updates
            let poll_url = format!(
                "{}/api/v1/machines/{}/config?since_version={}",
                cloud_url.trim_end_matches('/'),
                machine_id,
                version
            );
            if let Ok(resp) = client.get(&poll_url).bearer_auth(&api_key).send().await {
                if let Ok(remote) = resp.json::<RemoteConfigResp>().await {
                    if remote.config_version > version {
                        let next_pb = remote.paybill.unwrap_or(paybill);
                        let next_till = remote.till.unwrap_or(till);
                        let next_prefix = remote.account_prefix.unwrap_or(prefix);
                        let _ = sqlx::query(
                            "UPDATE machine_config SET paybill = ?1, till = ?2, account_prefix = ?3, config_version = ?4 WHERE id = 1",
                        )
                        .bind(&next_pb)
                        .bind(&next_till)
                        .bind(&next_prefix)
                        .bind(remote.config_version)
                        .execute(&db)
                        .await;

                        let _ = serial
                            .send_cmd(&PiCommand::SetPayConfig {
                                paybill: next_pb,
                                till: next_till,
                                account_prefix: next_prefix,
                            })
                            .await;
                    }
                }
            }
        }
    });
}