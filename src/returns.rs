//! Consumidor de return.received: credita a devolução uma vez por return_id, até o valor pago.
//! Com a reserva do pagamento ainda aberta, guarda e aplica na efetivação ou na liberação.
//! O que não entra na conta vai para a conta transitória e sai em return.unapplied.

use std::time::Duration;

use async_nats::jetstream::{
    self, AckKind,
    consumer::{AckPolicy, pull},
};
use futures::StreamExt;
use serde::Deserialize;
use serde_json::json;
use sqlx::{PgConnection, PgPool};

use crate::{
    Error,
    ledger::{Overflow, SPI_SETTLEMENT, book, changed, entry, valid_id},
    outbox,
};

/// Conta transitória das devoluções não aplicadas.
const SUSPENSE: &str = "internal:returns-suspense";
const CONSUMER: &str = "pay-ledger-ms";
// Devolução que falhou no banco volta depois disto; o return_id barra o efeito repetido.
const NAK_DELAY: Duration = Duration::from_secs(5);
// Espera antes de recriar o consumidor depois de perder o NATS.
const BACKOFF: Duration = Duration::from_secs(1);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReturnReceived {
    return_id: String,
    payment_id: String,
    account_id: String,
    amount_cents: i64,
}

struct Account {
    posted_cents: i64,
    reserved_cents: i64,
}

pub(crate) async fn consume_forever(pool: PgPool, js: jetstream::Context) {
    loop {
        if let Err(error) = consume(&pool, &js).await {
            tracing::warn!(%error, "consumidor de return.received parado; nova tentativa");
        }
        tokio::time::sleep(BACKOFF).await;
    }
}

async fn consume(pool: &PgPool, js: &jetstream::Context) -> Result<(), Error> {
    let config = pull::Config {
        durable_name: Some(CONSUMER.into()),
        filter_subject: "return.received".into(),
        // Confirmação manual, só depois do commit.
        ack_policy: AckPolicy::Explicit,
        ..Default::default()
    };
    let consumer = js
        .get_stream("PAY")
        .await?
        .get_or_create_consumer(CONSUMER, config)
        .await?;
    let mut messages = consumer.messages().await?;
    while let Some(message) = messages.next().await {
        handle(pool, message?).await;
    }
    Ok(())
}

async fn handle(pool: &PgPool, message: jetstream::Message) {
    let stored = match parse(&message) {
        Err(reason) => quarantine(pool, &message.payload, reason).await,
        Ok(ret) => apply(pool, &ret, &traceparent(&message)).await,
    };
    let acked = match stored {
        Ok(()) => message.ack().await,
        Err(error) => {
            tracing::warn!(%error, "return.received não gravada");
            // deviation: retentativa no caminho do dinheiro, idempotente por return_id; sem ela a devolução liquidada se perde.
            message.ack_with(AckKind::Nak(Some(NAK_DELAY))).await
        }
    };
    if let Err(error) = acked {
        // A mensagem volta; o return_id barra o efeito repetido.
        tracing::warn!(%error, "confirmação não chegou ao NATS");
    }
}

fn parse(message: &jetstream::Message) -> Result<ReturnReceived, &'static str> {
    let ret = serde_json::from_slice::<ReturnReceived>(&message.payload)
        .map_err(|_| "corpo fora do esquema de return.received")?;
    let valid = ret.amount_cents > 0
        && valid_id(&ret.return_id)
        && valid_id(&ret.payment_id)
        && valid_id(&ret.account_id);
    valid.then_some(ret).ok_or("valor ou id fora do contrato")
}

fn traceparent(message: &jetstream::Message) -> String {
    let received = message
        .headers
        .as_ref()
        .and_then(|h| h.get("traceparent"))
        .map_or("", |v| v.as_str());
    outbox::traceparent(received)
}

/// Mensagem que nunca vai passar: guardada crua para análise, e a fila segue.
async fn quarantine(pool: &PgPool, payload: &[u8], reason: &str) -> Result<(), Error> {
    sqlx::query!(
        "INSERT INTO quarantine (payload, reason) VALUES ($1, $2)",
        payload,
        reason
    )
    .execute(pool)
    .await?;
    tracing::error!(reason, "return.received em quarentena");
    Ok(())
}

async fn apply(pool: &PgPool, ret: &ReturnReceived, traceparent: &str) -> Result<(), Error> {
    let mut tx = pool.begin().await?;
    let claimed = sqlx::query_scalar!(
        r#"INSERT INTO return_received (return_id, payment_id, account_id, amount_cents, traceparent)
           VALUES ($1, $2, $3, $4, $5) ON CONFLICT (return_id) DO NOTHING RETURNING true AS "claimed!""#,
        ret.return_id,
        ret.payment_id,
        ret.account_id,
        ret.amount_cents,
        traceparent
    )
    .fetch_optional(&mut *tx)
    .await?;
    if claimed.is_none() {
        tracing::info!(return_id = ret.return_id, "devolução repetida; sem efeito");
        return Ok(());
    }
    resolve(&mut tx, ret, traceparent).await?;
    tx.commit().await?;
    Ok(())
}

/// Aplica as devoluções que esperavam a reserva do pagamento terminar, na ordem de chegada.
pub(crate) async fn resolve_pending(tx: &mut PgConnection, payment_id: &str) -> Result<(), Error> {
    let pending = sqlx::query!(
        "SELECT return_id, account_id, amount_cents, traceparent FROM return_received
         WHERE payment_id = $1 AND pending ORDER BY received_at, return_id",
        payment_id
    )
    .fetch_all(&mut *tx)
    .await?;
    sqlx::query!(
        "UPDATE return_received SET pending = false WHERE payment_id = $1 AND pending",
        payment_id
    )
    .execute(&mut *tx)
    .await?;
    for row in pending {
        let ret = ReturnReceived {
            return_id: row.return_id,
            payment_id: payment_id.to_owned(),
            account_id: row.account_id,
            amount_cents: row.amount_cents,
        };
        resolve(tx, &ret, &row.traceparent).await?;
    }
    Ok(())
}

/// Credita até o valor pago; com a reserva aberta, guarda para depois.
async fn resolve(
    tx: &mut PgConnection,
    ret: &ReturnReceived,
    traceparent: &str,
) -> Result<(), Error> {
    let account = sqlx::query_as!(
        Account,
        "SELECT posted_cents, reserved_cents FROM account WHERE id = $1 AND NOT closed FOR UPDATE",
        ret.account_id
    )
    .fetch_optional(&mut *tx)
    .await?;
    // Conta desconhecida também cai aqui, como encerrada (pergunta aberta ao Rafa).
    let Some(account) = account else {
        return post(tx, ret, None, 0, "ACCOUNT_CLOSED", traceparent).await;
    };
    let Some(paid) = paid(tx, ret).await? else {
        sqlx::query!(
            "UPDATE return_received SET pending = true WHERE return_id = $1",
            ret.return_id
        )
        .execute(tx)
        .await?;
        return Ok(());
    };
    let returned = sqlx::query_scalar!(
        r#"SELECT coalesce(sum(credited_cents), 0)::bigint AS "returned!"
           FROM return_received WHERE payment_id = $1"#,
        ret.payment_id
    )
    .fetch_one(&mut *tx)
    .await?;
    // Total devolvido nunca passa do valor pago (decisão do Rafa, 2026-12-14).
    let credited = ret.amount_cents.min(paid.saturating_sub(returned));
    post(
        tx,
        ret,
        Some(account),
        credited,
        "EXCEEDS_PAID_AMOUNT",
        traceparent,
    )
    .await
}

/// Valor pago na conta; None enquanto a reserva está aberta.
async fn paid(tx: &mut PgConnection, ret: &ReturnReceived) -> Result<Option<i64>, Error> {
    let reservation = sqlx::query!(
        "SELECT amount_cents, state FROM reservation WHERE payment_id = $1 AND account_id = $2",
        ret.payment_id,
        ret.account_id
    )
    .fetch_optional(tx)
    .await?;
    Ok(match reservation {
        Some(r) if r.state == "OPEN" => None,
        Some(r) if r.state == "SETTLED" => Some(r.amount_cents),
        // Liberada, ou sem reserva nesta conta: nada foi pago.
        _ => Some(0),
    })
}

/// Soma zero: sai da contrapartida do SPI o valor inteiro; entra na conta e na transitória.
async fn post(
    tx: &mut PgConnection,
    ret: &ReturnReceived,
    account: Option<Account>,
    credited: i64,
    reason: &str,
    traceparent: &str,
) -> Result<(), Error> {
    let transaction_id = format!("return:{}", ret.return_id);
    let from_spi = ret.amount_cents.checked_neg().ok_or(Overflow)?;
    book(
        tx,
        &transaction_id,
        SPI_SETTLEMENT,
        &ret.payment_id,
        from_spi,
    )
    .await?;
    if let Some(account) = account.filter(|_| credited > 0) {
        credit(tx, ret, &transaction_id, account, credited, traceparent).await?;
    }
    let unapplied = ret.amount_cents.checked_sub(credited).ok_or(Overflow)?;
    if unapplied > 0 {
        suspend(tx, ret, &transaction_id, unapplied, reason, traceparent).await?;
    }
    Ok(())
}

async fn credit(
    tx: &mut PgConnection,
    ret: &ReturnReceived,
    transaction_id: &str,
    account: Account,
    credited: i64,
    traceparent: &str,
) -> Result<(), Error> {
    let (entry_id, booked_at) = book(
        tx,
        transaction_id,
        &ret.account_id,
        &ret.payment_id,
        credited,
    )
    .await?;
    let posted = account.posted_cents.checked_add(credited).ok_or(Overflow)?;
    let entry = entry(entry_id, &ret.payment_id, credited, "CREDIT", booked_at)?;
    changed(
        tx,
        &ret.account_id,
        posted,
        account.reserved_cents,
        Some(entry),
        traceparent,
    )
    .await?;
    sqlx::query!(
        "UPDATE return_received SET credited_cents = $2 WHERE return_id = $1",
        ret.return_id,
        credited
    )
    .execute(tx)
    .await?;
    Ok(())
}

/// O que não entra vai para a conta transitória e sai em return.unapplied.
async fn suspend(
    tx: &mut PgConnection,
    ret: &ReturnReceived,
    transaction_id: &str,
    unapplied: i64,
    reason: &str,
    traceparent: &str,
) -> Result<(), Error> {
    book(tx, transaction_id, SUSPENSE, &ret.payment_id, unapplied).await?;
    let payload = json!({
        "return_id": ret.return_id,
        "payment_id": ret.payment_id,
        "account_id": ret.account_id,
        "amount_cents": unapplied,
        "reason": reason,
    });
    outbox::add(tx, "return.unapplied", payload, traceparent).await?;
    // Alerta: o log é o sinal até a métrica existir.
    tracing::warn!(
        return_id = ret.return_id,
        reason,
        "devolução não aplicada; valor na conta transitória"
    );
    Ok(())
}
