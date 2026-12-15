//! Consumidor de return.received: credita a devolução uma vez por return_id, até o valor pago.
//! O que não entra na conta vai para a conta transitória e sai em return.unapplied.

use std::time::Duration;

use async_nats::jetstream::{
    self, AckKind,
    consumer::{AckPolicy, pull},
};
use futures::StreamExt;
use serde::Deserialize;
use serde_json::json;
use sqlx::{PgConnection, PgPool, Postgres, Transaction};

use crate::{
    Error,
    ledger::{OVERFLOW, SPI_SETTLEMENT, book, changed, entry},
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
        // Tempo para aplicar antes da reentrega: bem acima do prazo de 5 s do banco.
        ack_wait: Duration::from_secs(30),
        // Na prática sem limite: devolução descartada é dinheiro que o SPI já liquidou e nunca entraria.
        max_deliver: i64::MAX,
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
    let acked = match parse(&message) {
        None => {
            // Nunca vai passar: sai da fila sem efeito, e o log avisa.
            tracing::error!("return.received inválido; descartado sem efeito");
            message.ack_with(AckKind::Term).await
        }
        Some(ret) => match apply(pool, &ret, &traceparent(&message)).await {
            Ok(()) => message.ack().await,
            Err(error) => {
                tracing::warn!(%error, return_id = ret.return_id, "devolução não gravada");
                message.ack_with(AckKind::Nak(Some(NAK_DELAY))).await
            }
        },
    };
    if let Err(error) = acked {
        // A mensagem volta depois do ack_wait; o return_id barra o efeito repetido.
        tracing::warn!(%error, "confirmação não chegou ao NATS");
    }
}

fn parse(message: &jetstream::Message) -> Option<ReturnReceived> {
    serde_json::from_slice::<ReturnReceived>(&message.payload)
        .ok()
        .filter(|r| {
            r.amount_cents > 0
                && !r.return_id.is_empty()
                && !r.payment_id.is_empty()
                && !r.account_id.is_empty()
        })
}

fn traceparent(message: &jetstream::Message) -> String {
    let received = message
        .headers
        .as_ref()
        .and_then(|h| h.get("traceparent"))
        .map_or("", |v| v.as_str());
    outbox::traceparent(received)
}

async fn apply(pool: &PgPool, ret: &ReturnReceived, traceparent: &str) -> Result<(), Error> {
    let mut tx = pool.begin().await?;
    let claimed = sqlx::query_scalar!(
        r#"INSERT INTO return_received (return_id, payment_id, account_id, amount_cents)
           VALUES ($1, $2, $3, $4) ON CONFLICT (return_id) DO NOTHING RETURNING true AS "claimed!""#,
        ret.return_id,
        ret.payment_id,
        ret.account_id,
        ret.amount_cents
    )
    .fetch_optional(&mut *tx)
    .await?;
    if claimed.is_none() {
        tracing::info!(return_id = ret.return_id, "devolução repetida; sem efeito");
        return Ok(());
    }
    let account = sqlx::query_as!(
        Account,
        "SELECT posted_cents, reserved_cents FROM account WHERE id = $1 AND NOT closed FOR UPDATE",
        ret.account_id
    )
    .fetch_optional(&mut *tx)
    .await?;
    // Conta encerrada ou desconhecida: nada entra.
    let (credited, reason) = match account {
        None => (0, "ACCOUNT_CLOSED"),
        Some(_) => (room(&mut tx, ret).await?, "EXCEEDS_PAID_AMOUNT"),
    };
    post(tx, ret, account, credited, reason, traceparent).await
}

struct Account {
    posted_cents: i64,
    reserved_cents: i64,
}

/// Quanto da devolução entra: o total devolvido nunca passa do valor pago (decisão do Rafa).
async fn room(tx: &mut PgConnection, ret: &ReturnReceived) -> Result<i64, Error> {
    let paid = sqlx::query_scalar!(
        "SELECT amount_cents FROM reservation
         WHERE payment_id = $1 AND account_id = $2 AND state = 'SETTLED'",
        ret.payment_id,
        ret.account_id
    )
    .fetch_optional(&mut *tx)
    .await?
    .unwrap_or(0);
    let returned = sqlx::query_scalar!(
        r#"SELECT coalesce(sum(credited_cents), 0)::bigint AS "returned!"
           FROM return_received WHERE payment_id = $1 AND return_id <> $2"#,
        ret.payment_id,
        ret.return_id
    )
    .fetch_one(&mut *tx)
    .await?;
    Ok(ret.amount_cents.min(paid.saturating_sub(returned).max(0)))
}

/// Soma zero: sai da contrapartida do SPI o valor inteiro; entra na conta e na transitória.
async fn post(
    mut tx: Transaction<'_, Postgres>,
    ret: &ReturnReceived,
    account: Option<Account>,
    credited: i64,
    reason: &str,
    traceparent: &str,
) -> Result<(), Error> {
    let transaction_id = format!("return:{}", ret.return_id);
    let from_spi = ret.amount_cents.checked_neg().ok_or(OVERFLOW)?;
    book(
        &mut tx,
        &transaction_id,
        SPI_SETTLEMENT,
        &ret.payment_id,
        from_spi,
    )
    .await?;
    if let Some(account) = account.filter(|_| credited > 0) {
        credit(
            &mut tx,
            ret,
            &transaction_id,
            account,
            credited,
            traceparent,
        )
        .await?;
    }
    let unapplied = ret.amount_cents.checked_sub(credited).ok_or(OVERFLOW)?;
    if unapplied > 0 {
        suspend(
            &mut tx,
            ret,
            &transaction_id,
            unapplied,
            reason,
            traceparent,
        )
        .await?;
    }
    tx.commit().await?;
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
    let posted = account.posted_cents.checked_add(credited).ok_or(OVERFLOW)?;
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
    sqlx::query!(
        "UPDATE return_received SET unapplied_reason = $2 WHERE return_id = $1",
        ret.return_id,
        reason
    )
    .execute(tx)
    .await?;
    Ok(())
}
