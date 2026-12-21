//! Run the HTTP API and each lane's send, receipt and finalized-history workers.
use clap::Parser;
use eyre::WrapErr;
use sqlx::Connection;
use std::{env, net, time};
use transaction_sender::{api, config, worker};

/// Serve the transaction sender HTTP API for a trusted local solver.
#[derive(clap::Parser)]
#[command(
    version,
    after_help = "Service startup requires DATABASE_URL, SENDER_NETWORKS, and the RPC endpoint and signer key environment variables named in each network profile."
)]
struct Cli {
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

/// An ownership session is never automatically reconnected. Stop the supervisor if it is lost.
async fn monitor(lease: &mut sqlx::PgConnection) -> sqlx::Error {
    loop {
        tokio::time::sleep(time::Duration::from_secs(1)).await;
        if let Err(error) = lease.ping().await {
            return error;
        }
    }
}
#[tokio::main]
async fn main() -> eyre::Result<()> {
    let addr = Cli::parse().listen;
    tracing_subscriber::fmt().with_target(false).init();
    let profiles = env::var("SENDER_NETWORKS").wrap_err("SENDER_NETWORKS required")?;
    let lanes = config::lanes(&profiles, |k| env::var(k).ok())?;
    let db = env::var("DATABASE_URL").wrap_err("DATABASE_URL required")?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(32)
        .connect(&db)
        .await
        .map_err(|_| eyre::eyre!("cannot open sender database"))?;
    let mut lease = sqlx::PgConnection::connect(&db)
        .await
        .map_err(|_| eyre::eyre!("cannot open ownership session"))?;
    let acquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock(7463910201)")
        .fetch_one(&mut lease)
        .await?;
    eyre::ensure!(acquired, "sender database already has an active supervisor");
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
        err=monitor(&mut lease)=>Err(eyre::Report::from(err).wrap_err("ownership session lost")),
        result=tokio::signal::ctrl_c()=>result.wrap_err("signal handler failed"),
    }
}
