use std::env;

use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();
    let db = env::var("DATABASE_URL")?.parse()?;
    let nats_url = env::var("NATS_URL")?;
    // 50051 é a porta de costume do gRPC.
    let addr = env::var("GRPC_ADDR").unwrap_or_else(|_| "0.0.0.0:50051".into());
    let listener = TcpListener::bind(addr).await?;
    pay_ledger_ms::run(listener, db, nats_url).await?;
    Ok(())
}
