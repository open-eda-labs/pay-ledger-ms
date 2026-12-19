//! Comandos do stream: reserva, efetivação e liberação. Cada comando é uma transação só: chave de
//! idempotência, efeito e outbox entram juntos ou nada entra.

use serde_json::{Value, json};
use sqlx::{PgConnection, PgPool};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

use crate::{
    Error, outbox,
    proto::{ExecuteRequest, ExecuteResponse, Outcome, execute_request::Command},
    returns,
};

/// Contrapartida no SPI de todo pagamento efetivado e de toda devolução recebida.
pub(crate) const SPI_SETTLEMENT: &str = "internal:spi-settlement";

/// Conflito nunca é repetição: nada foi guardado para este corpo.
const CONFLICT: (Outcome, bool) = (Outcome::Conflict, false);

/// Estouro de int64 em centavos: erro permanente, repetir dá o mesmo estouro.
#[derive(Debug)]
pub(crate) struct Overflow;

impl std::fmt::Display for Overflow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("estouro de int64 em centavos")
    }
}

impl std::error::Error for Overflow {}

/// Id do contrato: `^[A-Za-z0-9._:-]{1,64}$`.
pub(crate) fn valid_id(id: &str) -> bool {
    (1..=64).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b".:_-".contains(&b))
}

/// O que a chave de idempotência guarda: mesma chave com outro corpo é conflito.
struct Body<'a> {
    payment_id: &'a str,
    kind: &'static str,
    /// Conta e valor, só na reserva.
    reserve: Option<(&'a str, i64)>,
}

fn parse(req: &ExecuteRequest) -> Option<Body<'_>> {
    let (kind, reserve) = match req.command.as_ref()? {
        Command::Reserve(r) if r.amount_cents > 0 && valid_id(&r.account_id) => {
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
    (valid_id(&req.payment_id) && key == Some(kind)).then_some(Body {
        payment_id: &req.payment_id,
        kind,
        reserve,
    })
}

pub(crate) async fn execute(pool: &PgPool, req: ExecuteRequest) -> ExecuteResponse {
    let (outcome, duplicate) = match parse(&req) {
        None => CONFLICT,
        Some(body) => {
            let traceparent = outbox::traceparent(&req.traceparent);
            match apply(pool, &req.command_id, &body, &traceparent).await {
                Ok(result) => result,
                // Permanente: nada é guardado, e repetir daria o mesmo conflito.
                Err(error) if error.is::<Overflow>() => CONFLICT,
                Err(error) => {
                    // Falha antes ou durante o commit: o efeito pode ter sido gravado; a
                    // repetição com o mesmo command_id responde duplicate=true.
                    tracing::warn!(%error, command_id = req.command_id, "comando sem confirmação");
                    (Outcome::Retry, false)
                }
            }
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
        "SELECT account_id, amount_cents, outcome FROM command WHERE command_id = $1",
        command_id
    )
    .fetch_one(tx)
    .await?;
    // O command_id já fixa pagamento e comando; o corpo que sobra é conta e valor.
    let (account_id, amount_cents) = body.reserve.unzip();
    if (stored.account_id.as_deref(), stored.amount_cents) != (account_id, amount_cents) {
        return Ok(CONFLICT);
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
        .ok_or(Overflow)?;
    if amount_cents > available {
        return Ok(Outcome::InsufficientFunds);
    }
    let reserved = account
        .reserved_cents
        .checked_add(amount_cents)
        .ok_or(Overflow)?;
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
        .ok_or(Overflow)?;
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
    // Devoluções que chegaram com a reserva aberta entram agora, na mesma transação.
    returns::resolve_pending(tx, payment_id).await?;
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
    let posted = posted_cents.checked_sub(amount_cents).ok_or(Overflow)?;
    let debit = amount_cents.checked_neg().ok_or(Overflow)?;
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
    let available = posted_cents.checked_sub(reserved_cents).ok_or(Overflow)?;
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

#[cfg(test)]
mod tests {
    use super::valid_id;

    #[test]
    fn ids_follow_the_contract_pattern() {
        assert!(valid_id("acc-0001:x_y.z"));
        assert!(valid_id(&"a".repeat(64)));
        assert!(valid_id("a"));
        for invalid in ["", "tem espaço", "acentuação", "a/b", &"a".repeat(65)] {
            assert!(!valid_id(invalid), "{invalid}");
        }
    }
}
