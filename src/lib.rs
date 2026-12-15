//! pay-ledger-ms: único serviço que move saldo. Reserva, efetiva e libera pelo stream gRPC,
//! credita devoluções vindas do NATS e publica os eventos pelo outbox.

use std::{pin::Pin, time::Duration};

use futures::{Stream, StreamExt, future};
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status, Streaming, transport::Server};

mod ledger;
mod outbox;
mod returns;

pub mod proto {
    tonic::include_proto!("ledger.v1");
}

use proto::{ExecuteRequest, ExecuteResponse, ledger_service_server::LedgerServiceServer};

pub type Error = Box<dyn std::error::Error + Send + Sync>;

/// Janela do contrato: 32 comandos em voo por stream.
const WINDOW: usize = 32;
// Espera entre tentativas de migrar enquanto o banco não responde.
const STARTUP_RETRY: Duration = Duration::from_secs(1);

pub struct Ledger {
    pool: PgPool,
}

#[tonic::async_trait]
impl proto::ledger_service_server::LedgerService for Ledger {
    type ExecuteStream = Pin<Box<dyn Stream<Item = Result<ExecuteResponse, Status>> + Send>>;

    async fn execute(
        &self,
        request: Request<Streaming<ExecuteRequest>>,
    ) -> Result<Response<Self::ExecuteStream>, Status> {
        let pool = self.pool.clone();
        let responses = request
            .into_inner()
            .filter_map(|received| future::ready(received.ok()))
            .map(move |req| {
                let pool = pool.clone();
                async move { Ok(ledger::execute(&pool, req).await) }
            })
            // Comandos de contas diferentes andam juntos: uma conta presa não segura as outras.
            // Cada resposta sai depois do commit do seu comando, fora de ordem.
            .buffer_unordered(WINDOW);
        Ok(Response::new(Box::pin(responses)))
    }
}

/// Serve o gRPC no listener até `shutdown`. Fica "não pronto" no health até o banco responder e migrar.
pub async fn run(
    listener: TcpListener,
    db: PgConnectOptions,
    nats_url: String,
    shutdown: impl Future<Output = ()>,
) -> Result<(), Error> {
    let (reporter, health) = tonic_health::server::health_reporter();
    reporter
        .set_not_serving::<LedgerServiceServer<Ledger>>()
        .await;
    let pool = PgPoolOptions::new()
        // Uma janela inteira (32) presa numa conta travada ainda deixa 8 conexões para os outros
        // streams, o publicador e o consumidor. Acima disso o comando espera conexão até o prazo
        // e responde RETRY. A instância do PostgreSQL é dividida com os outros serviços.
        .max_connections(40)
        // Prazo para conseguir conexão; estourado, o comando responde RETRY sem gravar nada.
        .acquire_timeout(Duration::from_secs(5))
        // Prazo do servidor por comando: o banco aborta a transação, nada é gravado e a resposta é RETRY.
        .connect_lazy_with(db.options([("statement_timeout", "5s")]));
    // O NATS pode subir depois: os comandos não dependem dele, e o outbox guarda os eventos.
    let nats = async_nats::ConnectOptions::new()
        .retry_on_initial_connect()
        .connect(nats_url)
        .await?;
    let js = async_nats::jetstream::new(nats);

    let ready = pool.clone();
    tokio::spawn(async move {
        while let Err(error) = sqlx::migrate!().run(&ready).await {
            tracing::warn!(%error, "banco fora do ar; nova tentativa");
            tokio::time::sleep(STARTUP_RETRY).await;
        }
        tokio::spawn(outbox::publish_forever(ready.clone(), js.clone()));
        tokio::spawn(returns::consume_forever(ready, js));
        reporter.set_serving::<LedgerServiceServer<Ledger>>().await;
    });
    Server::builder()
        .add_service(health)
        .add_service(LedgerServiceServer::new(Ledger { pool }))
        .serve_with_incoming_shutdown(TcpListenerStream::new(listener), shutdown)
        .await?;
    Ok(())
}
