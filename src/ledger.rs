//! Comandos do stream: reserva, efetivação e liberação. Cada comando é uma transação só: chave de
//! idempotência, efeito e outbox entram juntos ou nada entra.

use serde_json::{Value, json};
use sqlx::{PgConnection, PgPool};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

use crate::{
    Error, outbox,
    proto::{ExecuteRequest, ExecuteResponse, Outcome, execute_request::Command},
};

/// Contrapartida no SPI de todo pagamento efetivado e de toda devolução recebida.
pub(crate) const SPI_SETTLEMENT: &str = "internal:spi-settlement";
pub(crate) const OVERFLOW: &str = "estouro de int64 em centavos";

/// O que a chave de idempotência guarda: mesma chave com outro corpo é conflito.
struct Body<'a> {
    payment_id: &'a str,
    kind: &'static str,
    /// Conta e valor, só na reserva.
    reserve: Option<(&'a str, i64)>,
}

fn parse(req: &ExecuteRequest) -> Option<Body<'_>> {
    let (kind, reserve) = match req.command.as_ref()? {
        Command::Reserve(r) if r.amount_cents > 0 && !r.account_id.is_empty() => {
            ("reserve", Some((r.account_id.as_str(), r.amount_cents)))
        }
        Command::Reserve(_) => return None,
        Command::Settle(_) => ("settle", None),
        Command::Release(_) => ("release", None),
    };
    let key = req
        .command_id
        .strip_prefix(req.payment_id.as_str())
        .and_then(|rest| rest.strip_prefix(':'));
    (!req.payment_id.is_empty() && key == Some(kind)).then_some(Body {
        payment_id: &req.payment_id,
        kind,
        reserve,
    })
}

pub(crate) async fn execute(pool: &PgPool, req: ExecuteRequest) -> ExecuteResponse {
    let (outcome, duplicate) = match parse(&req) {
        None => (Outcome::Conflict, false),
        Some(body) => {
            let traceparent = outbox::traceparent(&req.traceparent);
            apply(pool, &req.command_id, &body, &traceparent)
                .await
                .unwrap_or_else(|error| {
                    // A transação caiu antes do commit: nada foi gravado, o cliente repete.
                    tracing::warn!(%error, command_id = req.command_id, "comando não gravado");
                    (Outcome::Retry, false)
                })
        }
    };
    ExecuteResponse {
        command_id: req.command_id,
        outcome: outcome.into(),
        duplicate,
    }
}

async fn apply(
    pool: &PgPool,
    command_id: &str,
    body: &Body<'_>,
    traceparent: &str,
) -> Result<(Outcome, bool), Error> {
    let mut tx = pool.begin().await?;
    if !claim(&mut tx, command_id, body).await? {
        return stored(&mut tx, command_id, body).await;
    }
    let outcome = match body.reserve {
        Some((account_id, amount_cents)) => {
            reserve(
                &mut tx,
                body.payment_id,
                account_id,
                amount_cents,
                traceparent,
            )
            .await
        }
        None => finish(&mut tx, command_id, body, traceparent).await,
    }?;
    sqlx::query!(
        "UPDATE command SET outcome = $2 WHERE command_id = $1",
        command_id,
        i32::from(outcome)
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok((outcome, false))
}

/// Grava a chave primeiro: um repetido em paralelo espera este commit e lê o resultado guardado.
async fn claim(tx: &mut PgConnection, command_id: &str, body: &Body<'_>) -> Result<bool, Error> {
    let (account_id, amount_cents) = body.reserve.unzip();
    let claimed = sqlx::query_scalar!(
        r#"INSERT INTO command (command_id, payment_id, kind, account_id, amount_cents)
           VALUES ($1, $2, $3, $4, $5) ON CONFLICT (command_id) DO NOTHING RETURNING true AS "claimed!""#,
        command_id,
        body.payment_id,
        body.kind,
        account_id,
        amount_cents
    )
    .fetch_optional(tx)
    .await?;
    Ok(claimed.is_some())
}

/// Resultado guardado da chave: o mesmo, se o corpo é o mesmo; conflito, se não.
async fn stored(
    tx: &mut PgConnection,
    command_id: &str,
    body: &Body<'_>,
) -> Result<(Outcome, bool), Error> {
    let stored = sqlx::query!(
        "SELECT payment_id, kind, account_id, amount_cents, outcome FROM command WHERE command_id = $1",
        command_id
    )
    .fetch_one(tx)
    .await?;
    let (account_id, amount_cents) = body.reserve.unzip();
    let same = (
        stored.payment_id.as_str(),
        stored.kind.as_str(),
        stored.account_id.as_deref(),
        stored.amount_cents,
    ) == (body.payment_id, body.kind, account_id, amount_cents);
    if !same {
        return Ok((Outcome::Conflict, false));
    }
    let outcome = stored
        .outcome
        .ok_or("command sem outcome depois do commit")?;
    Ok((Outcome::try_from(outcome)?, true))
}

async fn reserve(
    tx: &mut PgConnection,
    payment_id: &str,
    account_id: &str,
    amount_cents: i64,
    traceparent: &str,
) -> Result<Outcome, Error> {
    // Trava só a linha desta conta: as outras seguem.
    let Some(account) = sqlx::query!(
        "SELECT closed, posted_cents, reserved_cents FROM account WHERE id = $1 FOR UPDATE",
        account_id
    )
    .fetch_optional(&mut *tx)
    .await?
    else {
        return Ok(Outcome::Conflict);
    };
    if account.closed {
        return Ok(Outcome::AccountClosed);
    }
    let available = account
        .posted_cents
        .checked_sub(account.reserved_cents)
        .ok_or(OVERFLOW)?;
    if amount_cents > available {
        return Ok(Outcome::InsufficientFunds);
    }
    let reserved = account
        .reserved_cents
        .checked_add(amount_cents)
        .ok_or(OVERFLOW)?;
    sqlx::query!(
        "INSERT INTO reservation (payment_id, account_id, amount_cents) VALUES ($1, $2, $3)",
        payment_id,
        account_id,
        amount_cents
    )
    .execute(&mut *tx)
    .await?;
    changed(
        tx,
        account_id,
        account.posted_cents,
        reserved,
        None,
        traceparent,
    )
    .await?;
    Ok(Outcome::Applied)
}

/// Efetiva ou libera a reserva aberta do pagamento. Reserva que já terminou é conflito.
async fn finish(
    tx: &mut PgConnection,
    command_id: &str,
    body: &Body<'_>,
    traceparent: &str,
) -> Result<Outcome, Error> {
    let payment_id = body.payment_id;
    let Some(account_id) = sqlx::query_scalar!(
        "SELECT account_id FROM reservation WHERE payment_id = $1",
        payment_id
    )
    .fetch_optional(&mut *tx)
    .await?
    else {
        return Ok(Outcome::Conflict);
    };
    // Sempre conta antes de reserva, na mesma ordem da reserva: sem impasse entre transações.
    let account = sqlx::query!(
        "SELECT posted_cents, reserved_cents FROM account WHERE id = $1 FOR UPDATE",
        account_id
    )
    .fetch_one(&mut *tx)
    .await?;
    let settle = body.kind == "settle";
    let Some(amount_cents) = sqlx::query_scalar!(
        "UPDATE reservation
         SET state = CASE WHEN $2 THEN 'SETTLED' ELSE 'RELEASED' END, finished_at = now()
         WHERE payment_id = $1 AND state = 'OPEN' RETURNING amount_cents",
        payment_id,
        settle
    )
    .fetch_optional(&mut *tx)
    .await?
    else {
        return Ok(Outcome::Conflict);
    };
    let reserved = account
        .reserved_cents
        .checked_sub(amount_cents)
        .ok_or(OVERFLOW)?;
    let (posted, entry) = if settle {
        debit(
            tx,
            command_id,
            &account_id,
            payment_id,
            account.posted_cents,
            amount_cents,
        )
        .await?
    } else {
        (account.posted_cents, None)
    };
    changed(tx, &account_id, posted, reserved, entry, traceparent).await?;
    Ok(Outcome::Applied)
}

/// Efetivação: tira da conta e põe na contrapartida do SPI, em soma zero.
async fn debit(
    tx: &mut PgConnection,
    command_id: &str,
    account_id: &str,
    payment_id: &str,
    posted_cents: i64,
    amount_cents: i64,
) -> Result<(i64, Option<Value>), Error> {
    let posted = posted_cents.checked_sub(amount_cents).ok_or(OVERFLOW)?;
    let debit = amount_cents.checked_neg().ok_or(OVERFLOW)?;
    let (entry_id, booked_at) = book(tx, command_id, account_id, payment_id, debit).await?;
    book(tx, command_id, SPI_SETTLEMENT, payment_id, amount_cents).await?;
    let entry = entry(entry_id, payment_id, amount_cents, "DEBIT", booked_at)?;
    Ok((posted, Some(entry)))
}

/// Grava um lançamento. Quem chama fecha a transação em soma zero.
pub(crate) async fn book(
    tx: &mut PgConnection,
    transaction_id: &str,
    account_id: &str,
    payment_id: &str,
    amount_cents: i64,
) -> Result<(i64, OffsetDateTime), Error> {
    let row = sqlx::query!(
        "INSERT INTO entry (transaction_id, account_id, payment_id, amount_cents)
         VALUES ($1, $2, $3, $4) RETURNING id, booked_at",
        transaction_id,
        account_id,
        payment_id,
        amount_cents
    )
    .fetch_one(tx)
    .await?;
    Ok((row.id, row.booked_at))
}

pub(crate) fn entry(
    entry_id: i64,
    payment_id: &str,
    amount_cents: i64,
    kind: &str,
    booked_at: OffsetDateTime,
) -> Result<Value, Error> {
    Ok(json!({
        "entry_id": entry_id.to_string(),
        "payment_id": payment_id,
        "amount_cents": amount_cents,
        "kind": kind,
        "booked_at": booked_at.format(&Rfc3339)?,
    }))
}

/// Grava o saldo novo da conta, sobe a versão e põe o ledger.changed no outbox.
pub(crate) async fn changed(
    tx: &mut PgConnection,
    account_id: &str,
    posted_cents: i64,
    reserved_cents: i64,
    entry: Option<Value>,
    traceparent: &str,
) -> Result<(), Error> {
    let version = sqlx::query_scalar!(
        "UPDATE account SET posted_cents = $2, reserved_cents = $3, version = version + 1
         WHERE id = $1 RETURNING version",
        account_id,
        posted_cents,
        reserved_cents
    )
    .fetch_one(&mut *tx)
    .await?;
    let available = posted_cents.checked_sub(reserved_cents).ok_or(OVERFLOW)?;
    let mut payload = json!({
        "account_id": account_id,
        "version": version,
        "posted_cents": posted_cents,
        "available_cents": available,
    });
    if let Some(entry) = entry {
        payload["entry"] = entry;
    }
    outbox::add(tx, "ledger.changed", payload, traceparent).await
}
