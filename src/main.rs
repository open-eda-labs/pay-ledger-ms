use std::env;

use tokio::{
    net::TcpListener,
    signal::unix::{SignalKind, signal},
};

#[tokio::main]
async fn main() -> Result<(), pay_ledger_ms::Error> {
    tracing_subscriber::fmt::init();
    let db = env::var("DATABASE_URL")?.parse()?;
    let nats_url = env::var("NATS_URL")?;
    // 50051 é a porta de costume do gRPC.
    let addr = env::var("GRPC_ADDR").unwrap_or_else(|_| "0.0.0.0:50051".into());
    let listener = TcpListener::bind(addr).await?;
    // SIGTERM do Kubernetes: para de aceitar e deixa os comandos em voo responderem.
    let mut term = signal(SignalKind::terminate())?;
    let shutdown = async move {
        term.recv().await;
    };
    pay_ledger_ms::run(listener, db, nats_url, shutdown).await
}
