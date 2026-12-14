//! pay-ledger-ms: único serviço que move saldo. Reserva, efetiva e libera pelo stream gRPC,
//! credita devoluções vindas do NATS e publica os eventos pelo outbox.

use std::time::Duration;

use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;

pub mod proto {
    tonic::include_proto!("ledger.v1");
}

use proto::ledger_service_server::LedgerServiceServer;

pub struct Ledger {
    pool: PgPool,
}

#[tonic::async_trait]
impl proto::ledger_service_server::LedgerService for Ledger {
    type ExecuteStream =
        tokio_stream::Empty<Result<proto::ExecuteResponse, tonic::Status>>;

    async fn execute(
        &self,
        _request: tonic::Request<tonic::Streaming<proto::ExecuteRequest>>,
    ) -> Result<tonic::Response<Self::ExecuteStream>, tonic::Status> {
        let _ = &self.pool;
        Err(tonic::Status::unimplemented("ainda não"))
    }
}

/// Serve o gRPC no listener. Fica "não pronto" no health até o banco responder e migrar.
pub async fn run(
    listener: TcpListener,
    db: PgConnectOptions,
    _nats_url: String,
) -> Result<(), tonic::transport::Error> {
    let (reporter, health) = tonic_health::server::health_reporter();
    reporter.set_not_serving::<LedgerServiceServer<Ledger>>().await;
    let pool = PgPoolOptions::new().connect_lazy_with(db);
    let ready = pool.clone();
    tokio::spawn(async move {
        while let Err(error) = sqlx::migrate!().run(&ready).await {
            tracing::warn!(%error, "banco fora do ar; nova tentativa em 1 s");
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        reporter.set_serving::<LedgerServiceServer<Ledger>>().await;
    });
    Server::builder()
        .add_service(health)
        .add_service(LedgerServiceServer::new(Ledger { pool }))
        .serve_with_incoming(TcpListenerStream::new(listener))
        .await
}
