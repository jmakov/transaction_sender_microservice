//! Run the HTTP API and each lane's send, receipt and finalized-history workers.
use clap::Parser;
use eyre::WrapErr;
use std::{env, net};
use transaction_sender::{api, config, worker};

/// Serve the transaction sender HTTP API for a trusted local solver.
#[derive(clap::Parser)]
#[command(
    version,
    after_help = "Set SENDER_NETWORKS and the RPC endpoint and signer key environment variables named in each network profile."
)]
struct Cli {
    /// PostgreSQL connection URL for sender state.
    #[arg(long, value_name = "URL", env = "DATABASE_URL", hide_env_values = true)]
    database_url: String,

    /// Loopback IP address and port for the HTTP listener.
    #[arg(
        long,
        value_name = "ADDR",
        env = "SENDER_LISTEN",
        hide_env_values = true,
        default_value = "127.0.0.1:8080",
        value_parser = loopback_address
    )]
    listen: net::SocketAddr,
}

/// Restrict the trusted solver API to local clients for every configuration source.
fn loopback_address(value: &str) -> eyre::Result<net::SocketAddr> {
    let addr: net::SocketAddr = value.parse().wrap_err("expected an IP address and port")?;
    eyre::ensure!(
        addr.ip().is_loopback(),
        "trusted solver API requires loopback"
    );
    Ok(addr)
}

#[tokio::main]
async fn main() -> eyre::Result<()> {
    let Cli {
        database_url,
        listen: addr,
    } = Cli::parse();
    tracing_subscriber::fmt().with_target(false).init();
    let profiles = env::var("SENDER_NETWORKS").wrap_err("SENDER_NETWORKS required")?;
    let lanes = config::lanes(&profiles, |k| env::var(k).ok())?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(32)
        .connect(&database_url)
        .await
        .map_err(|_| eyre::eyre!("cannot open sender database"))?;
    let app = api::router(pool.clone(), lanes.clone()).await?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let mut workers = tokio::task::JoinSet::new();
    for l in lanes {
        workers.spawn(worker::run(pool.clone(), l));
    }
    tracing::info!(%addr,event="sender.listening");
    tokio::select! {
        result=axum::serve(listener,app).into_future()=>result.wrap_err("HTTP listener stopped"),
        _=workers.join_next()=>Err(eyre::eyre!("lane worker stopped")),
        result=tokio::signal::ctrl_c()=>result.wrap_err("signal handler failed"),
    }
}
