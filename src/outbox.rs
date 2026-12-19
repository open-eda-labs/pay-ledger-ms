//! Outbox: a linha nasce na mesma transação do efeito; o publicador manda o que está sem marca,
//! nunca por id > último, e só marca depois da confirmação do JetStream.

use std::time::Duration;

use async_nats::{HeaderMap, jetstream};
use serde_json::Value;
use sqlx::{PgConnection, PgPool};
use time::format_description::well_known::Rfc3339;

use crate::Error;

const SOURCE: &str = "pay-ledger-ms";
// Linhas por transação do publicador; o resto sai no ciclo seguinte, sem espera.
const BATCH: i64 = 100;
// Espera quando não há nada a publicar: é a idade mínima de um evento parado.
const IDLE: Duration = Duration::from_millis(200);
// Espera depois de uma falha do banco ou do NATS.
const BACKOFF: Duration = Duration::from_secs(1);

pub(crate) async fn add(
    tx: &mut PgConnection,
    subject: &str,
    payload: Value,
    traceparent: &str,
) -> Result<(), Error> {
    sqlx::query!(
        "INSERT INTO outbox (subject, payload, traceparent) VALUES ($1, $2, $3)",
        subject,
        payload,
        traceparent
    )
    .execute(tx)
    .await?;
    Ok(())
}

/// O traceparent recebido, se for W3C válido; senão, um novo, porque todo evento leva um.
pub(crate) fn traceparent(received: &str) -> String {
    let lengths = received.split('-').map(str::len);
    let hex = received
        .chars()
        .all(|c| c == '-' || c.is_ascii_digit() || ('a'..='f').contains(&c));
    if received.starts_with("00-") && lengths.eq([2, 32, 16, 2]) && hex {
        return received.to_owned();
    }
    let trace = uuid::Uuid::new_v4().simple().to_string();
    let span = uuid::Uuid::new_v4().simple().to_string();
    format!("00-{trace}-{}-01", &span[..16])
}

pub(crate) async fn publish_forever(pool: PgPool, js: jetstream::Context) {
    loop {
        match publish_batch(&pool, &js).await {
            Ok(idle) => {
                if idle {
                    tokio::time::sleep(IDLE).await;
                }
            }
            Err(error) => {
                tracing::warn!(%error, "outbox não publicado; nova tentativa");
                tokio::time::sleep(BACKOFF).await;
            }
        }
    }
}

/// Publica um lote. `true` quando não havia nada a publicar.
async fn publish_batch(pool: &PgPool, js: &jetstream::Context) -> Result<bool, Error> {
    // Sem transação aberta durante a publicação: a conexão volta ao pool antes de falar com o NATS.
    // Outra réplica publicaria as mesmas linhas de novo; quem lê deduplica pelo ce-id.
    let rows = sqlx::query!(
        "SELECT id, subject, payload, traceparent, created_at FROM outbox
         WHERE published_at IS NULL ORDER BY id LIMIT $1",
        BATCH
    )
    .fetch_all(pool)
    .await?;
    let mut ids = Vec::with_capacity(rows.len());
    let mut confirmations = Vec::with_capacity(rows.len());
    for row in rows {
        let mut headers = HeaderMap::new();
        // ce-id é o id da linha: o mesmo em todo reenvio.
        headers.insert("ce-id", row.id.to_string().as_str());
        headers.insert("ce-source", SOURCE);
        headers.insert("ce-type", row.subject.as_str());
        headers.insert("ce-time", row.created_at.format(&Rfc3339)?.as_str());
        headers.insert("traceparent", row.traceparent.as_str());
        let confirmation = js
            .publish_with_headers(row.subject, headers, row.payload.to_string().into())
            .await?;
        confirmations.push(confirmation.into_future());
        ids.push(row.id);
    }
    // Marca só depois de todas as confirmações do JetStream; uma falha deixa o lote sem marca.
    futures::future::try_join_all(confirmations).await?;
    sqlx::query!(
        "UPDATE outbox SET published_at = now() WHERE id = ANY($1)",
        &ids
    )
    .execute(pool)
    .await?;
    Ok(ids.is_empty())
}

#[cfg(test)]
mod tests {
    use super::traceparent;

    const VALID: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    #[test]
    fn valid_traceparent_is_kept() {
        assert_eq!(traceparent(VALID), VALID);
    }

    #[test]
    fn invalid_traceparent_is_replaced_by_a_valid_one() {
        let invalid = [
            "",
            "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e47-00f067aa0ba902b7-0100",
            "00-4BF92F3577B34DA6A3CE929D0E0E4736-00F067AA0BA902B7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e47zz-00f067aa0ba902b7-01",
        ];
        for received in invalid {
            let new = traceparent(received);
            assert_ne!(new, received);
            assert_eq!(traceparent(&new), new, "o gerado precisa ser válido: {new}");
        }
    }
}
