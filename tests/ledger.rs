//! Testes do pay-ledger-ms contra PostgreSQL e NATS reais. Lê DATABASE_URL (papel pay_ledger) e
//! NATS_URL; quando faltam, cada teste sobe os próprios contêineres com Testcontainers.

use std::time::Duration;

use async_nats::{HeaderMap, jetstream};
use futures::StreamExt;
use pay_ledger_ms::proto::{
    ExecuteRequest, ExecuteResponse, Outcome, Release, Reserve, Settle, execute_request::Command,
    ledger_service_client::LedgerServiceClient,
};
use serde_json::{Value, json};
use sqlx::{
    Connection, PgConnection, PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};
use testcontainers_modules::postgres::Postgres;
use tokio::{
    net::{TcpListener, TcpStream},
    time::{sleep, timeout},
};
use tonic::transport::Channel;
use tonic_health::pb::{
    HealthCheckRequest, health_check_response::ServingStatus, health_client::HealthClient,
};

const SERVICE: &str = "ledger.v1.LedgerService";
const TRACEPARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
const WAIT: Duration = Duration::from_secs(20);
const NO_DOCKER: &str =
    "Testcontainers não alcançou o Docker: suba o dockerd ou defina DATABASE_URL e NATS_URL";
// Mesmas imagens, com digest, do compose.yaml do pay-platform.
const PG_TAG: &str = "18.7@sha256:64c8b0d31e4ab6ea665e8426ea406a94bf52de3c05b3a4a8bf713704eefa9328";
const NATS_TAG: &str =
    "2.11.17-alpine@sha256:e4bf19f15fd3218814a4e3c9e0064e1334bd8aa20d5984b9f1a0afd084f8cc00";

struct Infra {
    db_url: String,
    db: PgConnectOptions,
    nats_url: String,
    _pg: Option<ContainerAsync<Postgres>>,
    _nats: Option<ContainerAsync<GenericImage>>,
}

async fn infra() -> Infra {
    let (db_url, pg) = match std::env::var("DATABASE_URL") {
        Ok(url) => (url, None),
        Err(_) => {
            let pg = Postgres::default()
                .with_host_auth()
                .with_tag(PG_TAG)
                .start()
                .await
                .expect(NO_DOCKER);
            let host = format!(
                "{}:{}",
                pg.get_host().await.unwrap(),
                pg.get_host_port_ipv4(5432).await.unwrap()
            );
            let mut admin = PgConnection::connect(&format!("postgres://postgres@{host}/postgres"))
                .await
                .unwrap();
            sqlx::raw_sql(include_str!("roles.sql"))
                .execute(&mut admin)
                .await
                .unwrap();
            (format!("postgres://pay_ledger@{host}/postgres"), Some(pg))
        }
    };
    let (nats_url, nats) = match std::env::var("NATS_URL") {
        Ok(url) => (url, None),
        Err(_) => {
            let (url, nats) = start_nats().await;
            (url, Some(nats))
        }
    };
    create_stream(&nats_url).await;
    Infra {
        db: db_url.parse().unwrap(),
        db_url,
        nats_url,
        _pg: pg,
        _nats: nats,
    }
}

async fn start_nats() -> (String, ContainerAsync<GenericImage>) {
    let nats = GenericImage::new("nats", NATS_TAG)
        .with_exposed_port(4222.tcp())
        .with_wait_for(WaitFor::message_on_stderr("Server is ready"))
        .with_cmd(["-js"])
        .start()
        .await
        .expect(NO_DOCKER);
    let url = format!(
        "nats://{}:{}",
        nats.get_host().await.unwrap(),
        nats.get_host_port_ipv4(4222).await.unwrap()
    );
    (url, nats)
}

async fn create_stream(nats_url: &str) {
    let js = jetstream::new(async_nats::connect(nats_url).await.unwrap());
    // stream.json só traz o que a CLI exige; o resto é o padrão do JetStream, como no nats-init.
    let mut stream = serde_json::to_value(jetstream::stream::Config::default()).unwrap();
    let contract: Value =
        serde_json::from_str(include_str!("../contract/events/stream.json")).unwrap();
    for (key, value) in contract.as_object().unwrap() {
        stream[key] = value.clone();
    }
    js.get_or_create_stream(serde_json::from_value::<jetstream::stream::Config>(stream).unwrap())
        .await
        .unwrap();
}

struct Svc {
    client: LedgerServiceClient<Channel>,
    db: PgPool,
    nats: async_nats::Client,
    _infra: Infra,
}

async fn spawn_service(db: PgConnectOptions, nats_url: String) -> Channel {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(pay_ledger_ms::run(
        listener,
        db,
        nats_url,
        std::future::pending(),
    ));
    Channel::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap()
}

async fn health(channel: &Channel) -> i32 {
    HealthClient::new(channel.clone())
        .check(HealthCheckRequest {
            service: SERVICE.into(),
        })
        .await
        .map(|r| r.into_inner().status)
        .unwrap_or_default()
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

async fn wait_ready(channel: &Channel) {
    timeout(WAIT, async {
        while health(channel).await != ServingStatus::Serving as i32 {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("serviço não ficou pronto");
}

async fn start() -> Svc {
    start_with(infra().await).await
}

async fn start_with(infra: Infra) -> Svc {
    let channel = spawn_service(infra.db.clone(), infra.nats_url.clone()).await;
    wait_ready(&channel).await;
    Svc {
        client: LedgerServiceClient::new(channel),
        db: PgPoolOptions::new()
            .connect_with(infra.db.clone())
            .await
            .unwrap(),
        nats: async_nats::connect(&infra.nats_url).await.unwrap(),
        _infra: infra,
    }
}

fn uid(prefix: &str) -> String {
    format!("{prefix}-{}", uuid::Uuid::new_v4().simple())
}

fn request(payment: &str, kind: &str, command: Command) -> ExecuteRequest {
    ExecuteRequest {
        command_id: format!("{payment}:{kind}"),
        payment_id: payment.into(),
        traceparent: TRACEPARENT.into(),
        command: Some(command),
    }
}

fn reserve(payment: &str, account: &str, cents: i64) -> ExecuteRequest {
    let command = Command::Reserve(Reserve {
        account_id: account.into(),
        amount_cents: cents,
    });
    request(payment, "reserve", command)
}

fn settle(payment: &str) -> ExecuteRequest {
    request(payment, "settle", Command::Settle(Settle {}))
}

fn release(payment: &str) -> ExecuteRequest {
    request(payment, "release", Command::Release(Release {}))
}

async fn exec(
    client: &mut LedgerServiceClient<Channel>,
    reqs: Vec<ExecuteRequest>,
) -> Vec<ExecuteResponse> {
    let n = reqs.len();
    let mut out = client
        .execute(tokio_stream::iter(reqs))
        .await
        .unwrap()
        .into_inner();
    let mut responses = Vec::new();
    while responses.len() < n {
        responses.push(
            out.message()
                .await
                .unwrap()
                .expect("stream fechou antes da resposta"),
        );
    }
    responses
}

async fn exec_one(svc: &mut Svc, req: ExecuteRequest) -> ExecuteResponse {
    exec(&mut svc.client, vec![req]).await.remove(0)
}

fn outcome(r: &ExecuteResponse) -> Outcome {
    Outcome::try_from(r.outcome).unwrap()
}

/// Abre a conta com saldo inicial, lançado contra a conta interna de abertura (soma zero).
async fn open_account(db: &PgPool, cents: i64) -> String {
    let id = uid("acc");
    sqlx::query("INSERT INTO account (id, posted_cents, version) VALUES ($1, $2, 1)")
        .bind(&id)
        .bind(cents)
        .execute(db)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO entry (transaction_id, account_id, amount_cents)
         VALUES ('open:' || $1, $1, $2), ('open:' || $1, 'internal:opening', -$2)",
    )
    .bind(&id)
    .bind(cents)
    .execute(db)
    .await
    .unwrap();
    id
}

/// (lançado, reservado)
async fn balance(db: &PgPool, account: &str) -> (i64, i64) {
    sqlx::query_as("SELECT posted_cents, reserved_cents FROM account WHERE id = $1")
        .bind(account)
        .fetch_one(db)
        .await
        .unwrap()
}

async fn count(db: &PgPool, sql: &'static str, arg: &str) -> i64 {
    sqlx::query_scalar(sql)
        .bind(arg)
        .fetch_one(db)
        .await
        .unwrap()
}

/// Regras 1 a 4 do sistema, no banco inteiro.
async fn assert_books(db: &PgPool) {
    let unbalanced: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM (SELECT transaction_id FROM entry
         GROUP BY transaction_id HAVING sum(amount_cents) <> 0) t",
    )
    .fetch_one(db)
    .await
    .unwrap();
    assert_eq!(unbalanced, 0, "transação que não soma zero");
    let drift: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM account a WHERE posted_cents <>
         (SELECT coalesce(sum(amount_cents), 0) FROM entry e WHERE e.account_id = a.id)",
    )
    .fetch_one(db)
    .await
    .unwrap();
    assert_eq!(drift, 0, "saldo lançado difere da soma dos lançamentos");
    let reserved: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM account a WHERE reserved_cents <>
         (SELECT coalesce(sum(amount_cents), 0) FROM reservation r
          WHERE r.account_id = a.id AND r.state = 'OPEN')",
    )
    .fetch_one(db)
    .await
    .unwrap();
    assert_eq!(reserved, 0, "reservado difere das reservas abertas");
}

async fn pay(svc: &mut Svc, account: &str, cents: i64) -> String {
    let payment = uid("pay");
    let r = exec_one(svc, reserve(&payment, account, cents)).await;
    assert_eq!(outcome(&r), Outcome::Applied);
    let r = exec_one(svc, settle(&payment)).await;
    assert_eq!(outcome(&r), Outcome::Applied);
    payment
}

async fn publish_return(svc: &Svc, body: Value) {
    publish_return_with(&svc.nats, body).await;
}

async fn publish_return_with(nats: &async_nats::Client, body: Value) {
    let mut headers = HeaderMap::new();
    headers.insert("ce-id", uid("evt").as_str());
    headers.insert("ce-source", "pay-command-ms");
    headers.insert("ce-type", "return.received");
    headers.insert("ce-time", "2026-12-14T15:30:01Z");
    headers.insert("traceparent", TRACEPARENT);
    jetstream::new(nats.clone())
        .publish_with_headers("return.received", headers, body.to_string().into())
        .await
        .unwrap()
        .await
        .unwrap();
}

/// Próxima mensagem do assunto cujo corpo tem `key` igual a `value`.
async fn next_where(
    sub: &mut async_nats::Subscriber,
    key: &str,
    value: &str,
) -> async_nats::Message {
    timeout(WAIT, async {
        loop {
            let msg = sub.next().await.unwrap();
            let body: Value = serde_json::from_slice(&msg.payload).unwrap();
            if body[key] == value {
                assert_contract(&msg, &body);
                return msg;
            }
        }
    })
    .await
    .expect("evento não publicado")
}

fn schema(name: &str) -> Value {
    let path = format!(
        "{}/contract/events/{name}/schema.yaml",
        env!("CARGO_MANIFEST_DIR")
    );
    serde_yaml_ng::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

/// Corpo e cabeçalhos do evento publicado conferem com o contrato (contract/events).
fn assert_contract(msg: &async_nats::Message, body: &Value) {
    let subject = msg.subject.as_str();
    if let Err(error) = jsonschema::validate(&schema(subject), body) {
        panic!("{subject} fora do contrato: {error}: {body}");
    }
    let headers = msg.headers.as_ref().expect("evento sem cabeçalhos");
    let headers: serde_json::Map<String, Value> =
        ["ce-id", "ce-source", "ce-type", "ce-time", "traceparent"]
            .into_iter()
            .filter_map(|name| {
                headers
                    .get(name)
                    .map(|v| (name.to_owned(), json!(v.as_str())))
            })
            .collect();
    let headers = Value::Object(headers);
    if let Err(error) = jsonschema::validate(&schema("headers"), &headers) {
        panic!("cabeçalhos de {subject} fora do contrato: {error}: {headers}");
    }
    assert_eq!(headers["ce-source"], "pay-ledger-ms");
    assert_eq!(headers["ce-type"], subject);
}

/// Espera a devolução ser gravada (aplicada, pendente ou não aplicada).
async fn wait_return(db: &PgPool, return_id: &str) {
    timeout(WAIT, async {
        let rows = "SELECT count(*) FROM return_received WHERE return_id = $1";
        while count(db, rows, return_id).await == 0 {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("devolução não gravada");
}

/// Trava o outbox, roda `action` e derruba a sessão do banco que parou na gravação do outbox:
/// é o processo caindo entre a gravação do efeito e a do outbox.
async fn kill_at_outbox<T: Send + 'static>(
    db: &PgPool,
    action: impl Future<Output = T> + Send + 'static,
) -> T {
    let mut locker = db.begin().await.unwrap();
    sqlx::query("LOCK TABLE outbox IN EXCLUSIVE MODE")
        .execute(&mut *locker)
        .await
        .unwrap();
    let call = tokio::spawn(action);
    let pid: i32 = timeout(WAIT, async {
        loop {
            let pid = sqlx::query_scalar(
                "SELECT pid FROM pg_stat_activity
                 WHERE wait_event_type = 'Lock' AND query LIKE 'INSERT INTO outbox%'",
            )
            .fetch_optional(db)
            .await
            .unwrap();
            if let Some(pid) = pid {
                return pid;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("nada chegou ao outbox");
    let killed: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(pid)
        .fetch_one(db)
        .await
        .unwrap();
    assert!(killed);
    locker.rollback().await.unwrap();
    call.await.unwrap()
}

async fn wait_posted(db: &PgPool, account: &str, posted: i64) {
    timeout(WAIT, async {
        while balance(db, account).await.0 != posted {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("devolução não aplicada");
}

#[tokio::test]
async fn reserve_then_settle_moves_money_once() {
    let mut svc = start().await;
    let account = open_account(&svc.db, 10_000).await;
    let payment = uid("pay");

    let r = exec_one(&mut svc, reserve(&payment, &account, 1_050)).await;
    assert_eq!(outcome(&r), Outcome::Applied);
    assert_eq!(balance(&svc.db, &account).await, (10_000, 1_050));

    let r = exec_one(&mut svc, settle(&payment)).await;
    assert_eq!((outcome(&r), r.duplicate), (Outcome::Applied, false));
    let r = exec_one(&mut svc, settle(&payment)).await;
    assert_eq!((outcome(&r), r.duplicate), (Outcome::Applied, true));

    assert_eq!(balance(&svc.db, &account).await, (8_950, 0));
    let settle_id = format!("{payment}:settle");
    let sum = "SELECT coalesce(sum(amount_cents), 0)::bigint FROM entry WHERE transaction_id = $1";
    assert_eq!(count(&svc.db, sum, &settle_id).await, 0);
    let n = "SELECT count(*) FROM entry WHERE transaction_id = $1";
    assert_eq!(count(&svc.db, n, &settle_id).await, 2);
    let state = "SELECT count(*) FROM reservation WHERE payment_id = $1 AND state = 'SETTLED'";
    assert_eq!(count(&svc.db, state, &payment).await, 1);
    assert_books(&svc.db).await;
}

#[tokio::test]
async fn same_command_id_returns_stored_outcome() {
    let mut svc = start().await;
    let account = open_account(&svc.db, 1_000).await;
    let payment = uid("pay");

    let first = exec_one(&mut svc, reserve(&payment, &account, 400)).await;
    let second = exec_one(&mut svc, reserve(&payment, &account, 400)).await;
    assert_eq!(
        (outcome(&first), first.duplicate),
        (Outcome::Applied, false)
    );
    assert_eq!(
        (outcome(&second), second.duplicate),
        (Outcome::Applied, true)
    );
    assert_eq!(second.command_id, format!("{payment}:reserve"));

    // Recusa guardada também volta igual: AM04 é final.
    let poor = uid("pay");
    let first = exec_one(&mut svc, reserve(&poor, &account, 700)).await;
    let second = exec_one(&mut svc, reserve(&poor, &account, 700)).await;
    assert_eq!(
        (outcome(&first), first.duplicate),
        (Outcome::InsufficientFunds, false)
    );
    assert_eq!(
        (outcome(&second), second.duplicate),
        (Outcome::InsufficientFunds, true)
    );

    assert_eq!(balance(&svc.db, &account).await, (1_000, 400));
    let reservations = "SELECT count(*) FROM reservation WHERE account_id = $1";
    assert_eq!(count(&svc.db, reservations, &account).await, 1);
    let events = "SELECT count(*) FROM outbox WHERE payload->>'account_id' = $1";
    assert_eq!(count(&svc.db, events, &account).await, 1);
    assert_books(&svc.db).await;
}

#[tokio::test]
async fn same_command_id_different_body_is_conflict() {
    let mut svc = start().await;
    let account = open_account(&svc.db, 1_000).await;
    let other = open_account(&svc.db, 1_000).await;
    let payment = uid("pay");

    let r = exec_one(&mut svc, reserve(&payment, &account, 100)).await;
    assert_eq!(outcome(&r), Outcome::Applied);
    for changed in [
        reserve(&payment, &account, 200),
        reserve(&payment, &other, 100),
    ] {
        let r = exec_one(&mut svc, changed).await;
        assert_eq!((outcome(&r), r.duplicate), (Outcome::Conflict, false));
    }
    assert_eq!(balance(&svc.db, &account).await, (1_000, 100));
    assert_eq!(balance(&svc.db, &other).await, (1_000, 0));
    assert_books(&svc.db).await;
}

#[tokio::test]
async fn concurrent_reserves_never_overspend() {
    let svc = start().await;
    let account = open_account(&svc.db, 1_000).await;

    // 100 reservas de 100 em 4 streams de 25, todas ao mesmo tempo: saldo para 10.
    let streams = (0..4).map(|_| {
        let mut client = svc.client.clone();
        let reqs = (0..25)
            .map(|_| reserve(&uid("pay"), &account, 100))
            .collect();
        async move { exec(&mut client, reqs).await }
    });
    let responses = futures::future::join_all(streams).await.concat();

    let applied = responses
        .iter()
        .filter(|r| outcome(r) == Outcome::Applied)
        .count();
    let refused = responses
        .iter()
        .filter(|r| outcome(r) == Outcome::InsufficientFunds)
        .count();
    assert_eq!((applied, refused), (10, 90));
    assert_eq!(balance(&svc.db, &account).await, (1_000, 1_000));
    assert_books(&svc.db).await;
}

#[tokio::test]
async fn return_to_closed_account_emits_unapplied() {
    let mut svc = start().await;
    let account = open_account(&svc.db, 1_000).await;
    let payment = pay(&mut svc, &account, 300).await;
    sqlx::query("UPDATE account SET closed = true WHERE id = $1")
        .bind(&account)
        .execute(&svc.db)
        .await
        .unwrap();
    let mut unapplied = svc.nats.subscribe("return.unapplied").await.unwrap();

    let return_id = uid("ret");
    publish_return(
        &svc,
        json!({"return_id": return_id, "payment_id": payment, "account_id": account, "amount_cents": 200}),
    )
    .await;

    let msg = next_where(&mut unapplied, "return_id", &return_id).await;
    let body: Value = serde_json::from_slice(&msg.payload).unwrap();
    assert_eq!(
        body,
        json!({"return_id": return_id, "payment_id": payment, "account_id": account,
               "amount_cents": 200, "reason": "ACCOUNT_CLOSED"})
    );
    let headers = msg.headers.unwrap();
    assert_eq!(headers.get("ce-source").unwrap().as_str(), "pay-ledger-ms");
    assert_eq!(headers.get("ce-type").unwrap().as_str(), "return.unapplied");
    assert_eq!(headers.get("traceparent").unwrap().as_str(), TRACEPARENT);
    let ce_id = headers.get("ce-id").unwrap().as_str().to_owned();
    let row = "SELECT count(*) FROM outbox WHERE id::text = $1 AND subject = 'return.unapplied'";
    assert_eq!(count(&svc.db, row, &ce_id).await, 1);

    assert_eq!(balance(&svc.db, &account).await, (700, 0));
    let suspense = "SELECT coalesce(sum(amount_cents), 0)::bigint FROM entry
                    WHERE transaction_id = 'return:' || $1 AND account_id = 'internal:returns-suspense'";
    assert_eq!(count(&svc.db, suspense, &return_id).await, 200);
    assert_books(&svc.db).await;
}

#[tokio::test]
async fn return_exceeding_paid_amount_credits_up_to_paid() {
    let mut svc = start().await;
    let account = open_account(&svc.db, 1_000).await;
    let payment = pay(&mut svc, &account, 300).await;
    let mut unapplied = svc.nats.subscribe("return.unapplied").await.unwrap();
    let mut changed = svc.nats.subscribe("ledger.changed").await.unwrap();

    let first = uid("ret");
    publish_return(
        &svc,
        json!({"return_id": first, "payment_id": payment, "account_id": account, "amount_cents": 301}),
    )
    .await;
    let msg = next_where(&mut unapplied, "return_id", &first).await;
    let body: Value = serde_json::from_slice(&msg.payload).unwrap();
    assert_eq!(
        (body["amount_cents"].as_i64(), body["reason"].as_str()),
        (Some(1), Some("EXCEEDS_PAID_AMOUNT"))
    );
    assert_eq!(balance(&svc.db, &account).await, (1_000, 0));

    let msg = loop {
        let msg = next_where(&mut changed, "account_id", &account).await;
        let body: Value = serde_json::from_slice(&msg.payload).unwrap();
        if body["entry"]["kind"] == "CREDIT" {
            break body;
        }
    };
    assert_eq!(
        (
            msg["posted_cents"].as_i64(),
            msg["available_cents"].as_i64()
        ),
        (Some(1_000), Some(1_000))
    );
    assert_eq!(msg["entry"]["amount_cents"].as_i64(), Some(300));
    assert_eq!(msg["entry"]["payment_id"], payment.as_str());

    // Já devolvido tudo o que foi pago: a próxima devolução vai inteira para a conta transitória.
    let second = uid("ret");
    publish_return(
        &svc,
        json!({"return_id": second, "payment_id": payment, "account_id": account, "amount_cents": 100}),
    )
    .await;
    let msg = next_where(&mut unapplied, "return_id", &second).await;
    let body: Value = serde_json::from_slice(&msg.payload).unwrap();
    assert_eq!(
        (body["amount_cents"].as_i64(), body["reason"].as_str()),
        (Some(100), Some("EXCEEDS_PAID_AMOUNT"))
    );

    // Pagamento que o ledger não efetivou: nada foi pago, nada entra.
    let unknown = uid("ret");
    publish_return(
        &svc,
        json!({"return_id": unknown, "payment_id": uid("pay"), "account_id": account, "amount_cents": 50}),
    )
    .await;
    let msg = next_where(&mut unapplied, "return_id", &unknown).await;
    let body: Value = serde_json::from_slice(&msg.payload).unwrap();
    assert_eq!(
        (body["amount_cents"].as_i64(), body["reason"].as_str()),
        (Some(50), Some("EXCEEDS_PAID_AMOUNT"))
    );
    assert_eq!(balance(&svc.db, &account).await, (1_000, 0));
    assert_books(&svc.db).await;
}

#[tokio::test]
async fn repeated_return_id_credits_once() {
    let mut svc = start().await;
    let account = open_account(&svc.db, 1_000).await;
    let payment = pay(&mut svc, &account, 300).await;
    let ret = |id: &str, cents: i64| json!({"return_id": id, "payment_id": payment, "account_id": account, "amount_cents": cents});

    let repeated = uid("ret");
    publish_return(&svc, ret(&repeated, 100)).await;
    wait_posted(&svc.db, &account, 800).await;
    publish_return(&svc, ret(&repeated, 100)).await;
    // O consumidor processa em ordem: quando a seguinte entra, a repetida já passou.
    publish_return(&svc, ret(&uid("ret"), 50)).await;
    wait_posted(&svc.db, &account, 850).await;

    let rows = "SELECT count(*) FROM return_received WHERE payment_id = $1";
    assert_eq!(count(&svc.db, rows, &payment).await, 2);
    assert_books(&svc.db).await;
}

#[tokio::test]
async fn invalid_commands_are_conflict_without_effect() {
    let mut svc = start().await;
    let account = open_account(&svc.db, 1_000).await;

    let mut wrong_id = reserve(&uid("pay"), &account, 100);
    wrong_id.command_id = format!("{}:reserve", uid("pay"));
    let mut wrong_kind = settle(&uid("pay"));
    wrong_kind.command_id = format!("{}:reserve", wrong_kind.payment_id);
    let mut no_command = reserve(&uid("pay"), &account, 100);
    no_command.command = None;
    let invalid = vec![
        reserve(&uid("pay"), &account, 0),
        reserve(&uid("pay"), &account, -1),
        reserve(&uid("pay"), &account, i64::MIN),
        reserve(&uid("pay"), "", 100),
        reserve(&uid("pay"), "tem espaço", 100),
        reserve(&"p".repeat(65), &account, 100),
        reserve("", &account, 100),
        wrong_id,
        wrong_kind,
        no_command,
    ];
    let ids: Vec<String> = invalid.iter().map(|r| r.command_id.clone()).collect();
    for r in exec(&mut svc.client, invalid).await {
        assert_eq!(
            (outcome(&r), r.duplicate),
            (Outcome::Conflict, false),
            "{}",
            r.command_id
        );
    }
    for id in &ids {
        assert_eq!(
            count(
                &svc.db,
                "SELECT count(*) FROM command WHERE command_id = $1",
                id
            )
            .await,
            0
        );
    }

    // O maior int64 não estoura conta nenhuma: é só saldo insuficiente.
    let r = exec_one(&mut svc, reserve(&uid("pay"), &account, i64::MAX)).await;
    assert_eq!(outcome(&r), Outcome::InsufficientFunds);
    // O menor valor válido é um centavo.
    let tiny = open_account(&svc.db, 1).await;
    let r = exec_one(&mut svc, reserve(&uid("pay"), &tiny, 1)).await;
    assert_eq!(outcome(&r), Outcome::Applied);

    assert_eq!(balance(&svc.db, &account).await, (1_000, 0));
    let events = "SELECT count(*) FROM outbox WHERE payload->>'account_id' = $1";
    assert_eq!(count(&svc.db, events, &account).await, 0);
}

#[tokio::test]
async fn reservation_ends_only_once() {
    let mut svc = start().await;
    let account = open_account(&svc.db, 1_000).await;

    let released = uid("pay");
    assert_eq!(
        outcome(&exec_one(&mut svc, reserve(&released, &account, 100)).await),
        Outcome::Applied
    );
    assert_eq!(
        outcome(&exec_one(&mut svc, release(&released)).await),
        Outcome::Applied
    );
    assert_eq!(
        outcome(&exec_one(&mut svc, settle(&released)).await),
        Outcome::Conflict
    );

    let settled = pay(&mut svc, &account, 200).await;
    assert_eq!(
        outcome(&exec_one(&mut svc, release(&settled)).await),
        Outcome::Conflict
    );
    assert_eq!(
        outcome(&exec_one(&mut svc, settle(&uid("pay"))).await),
        Outcome::Conflict
    );

    assert_eq!(balance(&svc.db, &account).await, (800, 0));
    assert_books(&svc.db).await;
}

#[tokio::test]
async fn database_down_at_startup_is_not_ready_and_retries() {
    let infra = infra().await;
    let port = free_port();
    let target = format!("{}:{}", infra.db.get_host(), infra.db.get_port());
    let channel = spawn_service(
        infra.db.clone().host("127.0.0.1").port(port),
        infra.nats_url.clone(),
    )
    .await;

    sleep(Duration::from_secs(2)).await;
    assert_eq!(health(&channel).await, ServingStatus::NotServing as i32);

    // O banco "volta": um repasse TCP passa a atender na porta que o serviço tenta.
    let proxy = TcpListener::bind(("127.0.0.1", port)).await.unwrap();
    tokio::spawn(async move {
        loop {
            let (mut inbound, _) = proxy.accept().await.unwrap();
            let target = target.clone();
            tokio::spawn(async move {
                let mut outbound = TcpStream::connect(target).await.unwrap();
                let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
            });
        }
    });
    wait_ready(&channel).await;

    let db = PgPoolOptions::new()
        .connect_with(infra.db.clone())
        .await
        .unwrap();
    let account = open_account(&db, 1_000).await;
    let mut client = LedgerServiceClient::new(channel);
    let r = exec(&mut client, vec![reserve(&uid("pay"), &account, 100)])
        .await
        .remove(0);
    assert_eq!(outcome(&r), Outcome::Applied);
}

#[tokio::test]
async fn binary_reads_env_and_stops_on_sigterm() {
    let infra = infra().await;
    let port = free_port();
    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_pay-ledger-ms"))
        .env("DATABASE_URL", &infra.db_url)
        .env("NATS_URL", &infra.nats_url)
        .env("GRPC_ADDR", format!("127.0.0.1:{port}"))
        .spawn()
        .unwrap();
    let channel = timeout(WAIT, async {
        loop {
            if let Ok(channel) = Channel::from_shared(format!("http://127.0.0.1:{port}"))
                .unwrap()
                .connect()
                .await
            {
                return channel;
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("binário não abriu a porta");
    wait_ready(&channel).await;
    drop(channel);

    let killed = std::process::Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(killed.success());
    let status = tokio::task::spawn_blocking(move || child.wait().unwrap())
        .await
        .unwrap();
    assert!(status.success(), "saída depois do SIGTERM: {status}");
}

#[tokio::test]
async fn return_redelivered_after_database_failure() {
    let mut svc = start().await;
    let account = open_account(&svc.db, 1_000).await;
    let payment = pay(&mut svc, &account, 300).await;

    // O banco não aceita a gravação por mais que o prazo de 5 s: a devolução não é confirmada.
    let mut locker = svc.db.begin().await.unwrap();
    sqlx::query("LOCK TABLE return_received IN EXCLUSIVE MODE")
        .execute(&mut *locker)
        .await
        .unwrap();
    publish_return(
        &svc,
        json!({"return_id": uid("ret"), "payment_id": payment, "account_id": account, "amount_cents": 100}),
    )
    .await;
    sleep(Duration::from_secs(6)).await;
    locker.rollback().await.unwrap();

    // Volta do NATS e entra uma vez.
    wait_posted(&svc.db, &account, 800).await;
    let rows = "SELECT count(*) FROM return_received WHERE payment_id = $1";
    assert_eq!(count(&svc.db, rows, &payment).await, 1);
    assert_books(&svc.db).await;
}

#[tokio::test]
async fn blocked_account_does_not_delay_others() {
    let svc = start().await;
    let blocked = open_account(&svc.db, 1_000).await;
    let mut others = Vec::new();
    for _ in 0..5 {
        others.push(open_account(&svc.db, 1_000).await);
    }

    let mut blocker = svc.db.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM account WHERE id = $1 FOR UPDATE")
        .bind(&blocked)
        .execute(&mut *blocker)
        .await
        .unwrap();

    // Um stream com a janela inteira, 32 comandos, presa na conta travada.
    let stuck: Vec<ExecuteRequest> = (0..32)
        .map(|_| reserve(&uid("pay"), &blocked, 10))
        .collect();
    let mut client = svc.client.clone();
    let stuck = tokio::spawn(async move { exec(&mut client, stuck).await });
    sleep(Duration::from_millis(300)).await;

    // Outro stream, com outras contas, anda enquanto isso.
    let free = others
        .iter()
        .map(|a| reserve(&uid("pay"), a, 100))
        .collect();
    let mut client = svc.client.clone();
    let responses = timeout(Duration::from_secs(3), exec(&mut client, free))
        .await
        .expect("conta livre esperou a conta bloqueada");
    assert!(responses.iter().all(|r| outcome(r) == Outcome::Applied));
    assert!(!stuck.is_finished());

    blocker.rollback().await.unwrap();
    let responses = timeout(Duration::from_secs(3), stuck)
        .await
        .expect("conta bloqueada não andou depois de liberada")
        .unwrap();
    assert_eq!(
        responses
            .iter()
            .filter(|r| outcome(r) == Outcome::Applied)
            .count(),
        32
    );
    assert_eq!(balance(&svc.db, &blocked).await, (1_000, 320));
    assert_books(&svc.db).await;
}

#[tokio::test]
async fn outbox_row_exists_iff_effect_exists() {
    let mut svc = start().await;
    let account = open_account(&svc.db, 1_000).await;
    let payment = uid("pay");
    let events = "SELECT count(*) FROM outbox WHERE payload->>'account_id' = $1";
    let commands = "SELECT count(*) FROM command WHERE payment_id = $1";
    let open = "SELECT count(*) FROM reservation WHERE payment_id = $1 AND state = 'OPEN'";

    // Reserva: cai entre efeito e outbox, nada fica; o cliente repete e entra uma vez.
    let mut client = svc.client.clone();
    let req = reserve(&payment, &account, 300);
    let r = kill_at_outbox(&svc.db, async move { exec(&mut client, vec![req]).await }).await;
    assert_eq!((outcome(&r[0]), r[0].duplicate), (Outcome::Retry, false));
    assert_eq!(count(&svc.db, open, &payment).await, 0);
    assert_eq!(count(&svc.db, commands, &payment).await, 0);
    assert_eq!(count(&svc.db, events, &account).await, 0);
    assert_eq!(balance(&svc.db, &account).await, (1_000, 0));
    let r = exec_one(&mut svc, reserve(&payment, &account, 300)).await;
    assert_eq!((outcome(&r), r.duplicate), (Outcome::Applied, false));
    assert_eq!(count(&svc.db, events, &account).await, 1);

    // Efetivação: idem.
    let mut client = svc.client.clone();
    let req = settle(&payment);
    let r = kill_at_outbox(&svc.db, async move { exec(&mut client, vec![req]).await }).await;
    assert_eq!(outcome(&r[0]), Outcome::Retry);
    assert_eq!(count(&svc.db, open, &payment).await, 1);
    assert_eq!(count(&svc.db, commands, &payment).await, 1);
    assert_eq!(count(&svc.db, events, &account).await, 1);
    assert_eq!(balance(&svc.db, &account).await, (1_000, 300));
    let r = exec_one(&mut svc, settle(&payment)).await;
    assert_eq!((outcome(&r), r.duplicate), (Outcome::Applied, false));
    assert_eq!(count(&svc.db, events, &account).await, 2);
    assert_eq!(balance(&svc.db, &account).await, (700, 0));

    // Devolução: cai, não é confirmada no NATS, volta e entra uma vez.
    let return_id = uid("ret");
    let body = json!({"return_id": return_id, "payment_id": payment, "account_id": account, "amount_cents": 100});
    let nats = svc.nats.clone();
    kill_at_outbox(
        &svc.db,
        async move { publish_return_with(&nats, body).await },
    )
    .await;
    let rows = "SELECT count(*) FROM return_received WHERE return_id = $1";
    assert_eq!(count(&svc.db, rows, &return_id).await, 0);
    assert_eq!(balance(&svc.db, &account).await, (700, 0));
    wait_posted(&svc.db, &account, 800).await;
    assert_eq!(count(&svc.db, rows, &return_id).await, 1);
    assert_eq!(count(&svc.db, events, &account).await, 3);
    assert_books(&svc.db).await;
}

#[tokio::test]
async fn invalid_return_is_quarantined_without_effect() {
    let mut svc = start().await;
    let account = open_account(&svc.db, 1_000).await;
    let payment = pay(&mut svc, &account, 300).await;
    let ret = |id: &str, cents: i64| json!({"return_id": id, "payment_id": payment, "account_id": account, "amount_cents": cents});

    let mut invalid = vec![
        ret(&uid("ret"), 0),
        json!(format!("não é uma devolução {payment}")),
    ];
    let mut extra = ret(&uid("ret"), 100);
    extra["extra"] = json!(1);
    invalid.push(extra);
    for field in ["return_id", "payment_id", "account_id"] {
        for bad in ["", "tem espaço", &"x".repeat(65)] {
            let mut body = ret(&uid("ret"), 100);
            body[field] = json!(bad);
            invalid.push(body);
        }
    }
    let n = i64::try_from(invalid.len()).unwrap();
    for body in invalid {
        publish_return(&svc, body).await;
    }
    // A fila segue: a devolução válida seguinte, de um centavo, entra.
    publish_return(&svc, ret(&uid("ret"), 1)).await;
    wait_posted(&svc.db, &account, 701).await;

    let by_payment = "SELECT count(*) FROM return_received WHERE payment_id = $1";
    assert_eq!(count(&svc.db, by_payment, &payment).await, 1);
    let by_account = "SELECT count(*) FROM return_received WHERE account_id = $1";
    assert_eq!(count(&svc.db, by_account, &account).await, 1);
    // Cada inválida ficou guardada, crua, na quarentena; as com payment_id ou account_id
    // trocados ainda levam o outro, então todas casam por um dos dois.
    let quarantined = "SELECT count(*) FROM quarantine
                       WHERE convert_from(payload, 'UTF8') LIKE '%' || $1 || '%'";
    let by_payment = count(&svc.db, quarantined, &payment).await;
    assert!(by_payment >= 1);
    let total: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM quarantine
         WHERE convert_from(payload, 'UTF8') LIKE '%' || $1 || '%'
            OR convert_from(payload, 'UTF8') LIKE '%' || $2 || '%'",
    )
    .bind(&payment)
    .bind(&account)
    .fetch_one(&svc.db)
    .await
    .unwrap();
    assert_eq!(total, n);
    // Nenhuma ficou esperando reentrega: todas foram confirmadas depois de gravadas.
    let mut consumer: jetstream::consumer::PullConsumer = jetstream::new(svc.nats.clone())
        .get_stream("PAY")
        .await
        .unwrap()
        .get_consumer("pay-ledger-ms")
        .await
        .unwrap();
    timeout(Duration::from_secs(3), async {
        loop {
            let info = consumer.info().await.unwrap();
            if (info.num_ack_pending, info.num_pending) == (0, 0) {
                return;
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("devolução inválida esperando reentrega");
    assert_books(&svc.db).await;
}

#[tokio::test]
async fn return_before_settle_is_credited_on_settle() {
    let mut svc = start().await;
    let account = open_account(&svc.db, 1_000).await;
    let payment = uid("pay");
    let r = exec_one(&mut svc, reserve(&payment, &account, 300)).await;
    assert_eq!(outcome(&r), Outcome::Applied);
    let mut unapplied = svc.nats.subscribe("return.unapplied").await.unwrap();
    let mut changed = svc.nats.subscribe("ledger.changed").await.unwrap();

    // A devolução chega com a reserva ainda aberta: fica guardada, sem efeito.
    let return_id = uid("ret");
    publish_return(
        &svc,
        json!({"return_id": return_id, "payment_id": payment, "account_id": account, "amount_cents": 400}),
    )
    .await;
    wait_return(&svc.db, &return_id).await;
    assert_eq!(balance(&svc.db, &account).await, (1_000, 300));
    let entries = "SELECT count(*) FROM entry WHERE transaction_id = 'return:' || $1";
    assert_eq!(count(&svc.db, entries, &return_id).await, 0);

    // A efetivação aplica a pendente na mesma transação: entra até o valor pago.
    let r = exec_one(&mut svc, settle(&payment)).await;
    assert_eq!(outcome(&r), Outcome::Applied);
    assert_eq!(balance(&svc.db, &account).await, (1_000, 0));
    let msg = next_where(&mut unapplied, "return_id", &return_id).await;
    let body: Value = serde_json::from_slice(&msg.payload).unwrap();
    assert_eq!(
        (body["amount_cents"].as_i64(), body["reason"].as_str()),
        (Some(100), Some("EXCEEDS_PAID_AMOUNT"))
    );
    let credit = loop {
        let msg = next_where(&mut changed, "account_id", &account).await;
        let body: Value = serde_json::from_slice(&msg.payload).unwrap();
        if body["entry"]["kind"] == "CREDIT" {
            break body;
        }
    };
    assert_eq!(credit["entry"]["amount_cents"].as_i64(), Some(300));
    assert_eq!(credit["posted_cents"].as_i64(), Some(1_000));
    assert_books(&svc.db).await;
}

#[tokio::test]
async fn return_on_released_reservation_goes_to_suspense() {
    let mut svc = start().await;
    let account = open_account(&svc.db, 1_000).await;
    let mut unapplied = svc.nats.subscribe("return.unapplied").await.unwrap();

    // Reserva já liberada: nada foi pago, nada entra.
    let released = uid("pay");
    assert_eq!(
        outcome(&exec_one(&mut svc, reserve(&released, &account, 300)).await),
        Outcome::Applied
    );
    assert_eq!(
        outcome(&exec_one(&mut svc, release(&released)).await),
        Outcome::Applied
    );
    let first = uid("ret");
    publish_return(
        &svc,
        json!({"return_id": first, "payment_id": released, "account_id": account, "amount_cents": 100}),
    )
    .await;
    let msg = next_where(&mut unapplied, "return_id", &first).await;
    let body: Value = serde_json::from_slice(&msg.payload).unwrap();
    assert_eq!(
        (body["amount_cents"].as_i64(), body["reason"].as_str()),
        (Some(100), Some("EXCEEDS_PAID_AMOUNT"))
    );

    // Pendente numa reserva que depois é liberada: vai inteira para a transitória.
    let pending = uid("pay");
    assert_eq!(
        outcome(&exec_one(&mut svc, reserve(&pending, &account, 300)).await),
        Outcome::Applied
    );
    let second = uid("ret");
    publish_return(
        &svc,
        json!({"return_id": second, "payment_id": pending, "account_id": account, "amount_cents": 200}),
    )
    .await;
    wait_return(&svc.db, &second).await;
    assert_eq!(
        outcome(&exec_one(&mut svc, release(&pending)).await),
        Outcome::Applied
    );
    let msg = next_where(&mut unapplied, "return_id", &second).await;
    let body: Value = serde_json::from_slice(&msg.payload).unwrap();
    assert_eq!(
        (body["amount_cents"].as_i64(), body["reason"].as_str()),
        (Some(200), Some("EXCEEDS_PAID_AMOUNT"))
    );
    assert_eq!(balance(&svc.db, &account).await, (1_000, 0));
    assert_books(&svc.db).await;
}

#[tokio::test]
async fn ledger_changed_follows_every_change() {
    let mut svc = start().await;
    let account = open_account(&svc.db, 1_000).await;
    let mut changed = svc.nats.subscribe("ledger.changed").await.unwrap();
    let (a, b) = (uid("pay"), uid("pay"));

    for req in [
        reserve(&a, &account, 300),
        reserve(&b, &account, 200),
        settle(&a),
        release(&b),
    ] {
        assert_eq!(outcome(&exec_one(&mut svc, req).await), Outcome::Applied);
    }
    let mut events = Vec::new();
    for _ in 0..4 {
        let msg = next_where(&mut changed, "account_id", &account).await;
        events.push(serde_json::from_slice::<Value>(&msg.payload).unwrap());
    }
    let state: Vec<_> = events
        .iter()
        .map(|e| {
            (
                e["version"].as_i64(),
                e["posted_cents"].as_i64(),
                e["available_cents"].as_i64(),
            )
        })
        .collect();
    // A abertura é a versão 1; cada mudança sobe 1.
    assert_eq!(
        state,
        [
            (Some(2), Some(1_000), Some(700)),
            (Some(3), Some(1_000), Some(500)),
            (Some(4), Some(700), Some(500)),
            (Some(5), Some(700), Some(700)),
        ]
    );
    assert!(events[0].get("entry").is_none());
    assert!(events[3].get("entry").is_none());
    let debit = &events[2]["entry"];
    assert_eq!(
        (
            debit["kind"].as_str(),
            debit["amount_cents"].as_i64(),
            debit["payment_id"].as_str()
        ),
        (Some("DEBIT"), Some(300), Some(a.as_str()))
    );
}

#[tokio::test]
async fn outbox_marks_only_after_jetstream_confirms() {
    // NATS próprio, sem o stream: o JetStream não confirma nada.
    let mut infra = infra().await;
    let (nats_url, nats) = start_nats().await;
    infra.nats_url = nats_url.clone();
    infra._nats = Some(nats);
    let mut svc = start_with(infra).await;
    let account = open_account(&svc.db, 1_000).await;
    let r = exec_one(&mut svc, reserve(&uid("pay"), &account, 100)).await;
    assert_eq!(outcome(&r), Outcome::Applied);

    let unmarked =
        "SELECT count(*) FROM outbox WHERE payload->>'account_id' = $1 AND published_at IS NULL";
    sleep(Duration::from_secs(2)).await;
    assert_eq!(count(&svc.db, unmarked, &account).await, 1);

    let mut changed = svc.nats.subscribe("ledger.changed").await.unwrap();
    create_stream(&nats_url).await;
    next_where(&mut changed, "account_id", &account).await;
    timeout(WAIT, async {
        while count(&svc.db, unmarked, &account).await != 0 {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("linha confirmada continuou sem marca");
}

#[tokio::test]
async fn concurrent_same_command_id_has_one_effect() {
    let svc = start().await;
    let account = open_account(&svc.db, 1_000).await;
    let payment = uid("pay");

    let streams = (0..10).map(|_| {
        let mut client = svc.client.clone();
        let req = reserve(&payment, &account, 100);
        async move { exec(&mut client, vec![req]).await.remove(0) }
    });
    let responses = futures::future::join_all(streams).await;
    assert!(responses.iter().all(|r| outcome(r) == Outcome::Applied));
    assert_eq!(responses.iter().filter(|r| !r.duplicate).count(), 1);
    assert_eq!(balance(&svc.db, &account).await, (1_000, 100));
    let events = "SELECT count(*) FROM outbox WHERE payload->>'account_id' = $1";
    assert_eq!(count(&svc.db, events, &account).await, 1);
}
