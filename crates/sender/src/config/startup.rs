//! Issue worker handles and HTTP state only after checking every outstanding obligation.
use eyre::WrapErr;
use std::{collections, sync};

/// The endpoint, signer and database checked together during startup.
///
/// A pass always uses the restored database.
///
/// ```compile_fail,E0061
/// use transaction_sender::config;
/// async fn substitute_pool(lane: config::RestoredLane, other: sqlx::PgPool) {
///     lane.send_once(&other).await;
/// }
/// ```
#[derive(Clone)]
pub struct RestoredLane {
    pool: sqlx::PgPool,
    config: sync::Arc<super::Lane>,
}

impl RestoredLane {
    /// Borrow the database and profile as a pair for a worker pass.
    pub(crate) fn parts(&self) -> (&sqlx::PgPool, &super::Lane) {
        (&self.pool, &self.config)
    }

    /// The immutable account policy used for admission.
    pub(crate) fn config(&self) -> &super::Lane {
        &self.config
    }
}

/// The complete set of lanes required to serve this database.
///
/// Starting the supervisor consumes the set.
///
/// ```compile_fail,E0382
/// use transaction_sender::config;
/// fn start_twice(restored: config::RestoredLanes) {
///     let running = restored.start();
///     restored.start();
/// }
/// ```
pub struct RestoredLanes {
    pool: sqlx::PgPool,
    lanes: Vec<RestoredLane>,
}

impl super::ConfiguredLanes {
    /// Reconcile configured identities and saved receipts before exposing any worker or route.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use transaction_sender::config;
    /// async fn run(lanes: config::ConfiguredLanes, pool: sqlx::PgPool,
    ///              listener: tokio::net::TcpListener) -> eyre::Result<()> {
    ///     let restored = lanes.restore(pool).await?;
    ///     restored.start().serve(listener).await
    /// }
    /// ```
    ///
    /// # Errors
    /// Fails if a required account is missing or the database cannot be restored.
    pub async fn restore(self, pool: sqlx::PgPool) -> eyre::Result<RestoredLanes> {
        let configured: collections::HashSet<_> = self
            .profiles()
            .iter()
            .map(|lane| (lane.chain.to_string(), lane.address.to_string()))
            .collect();
        let required = sqlx::query_as::<_, (String, String)>(
            "SELECT chain,sender FROM sender_lanes l WHERE EXISTS (
            SELECT FROM intents i WHERE (i.chain,i.sender)=(l.chain,l.sender)
            AND i.stage NOT IN ('expired_before_broadcast','refused')) ORDER BY chain,sender",
        )
        .fetch_all(&pool)
        .await?;
        for lane in required {
            eyre::ensure!(
                configured.contains(&lane),
                "restore required sender lane for chain {} sender {}",
                lane.0,
                lane.1
            );
        }
        crate::store::verify_saved_receipts(&pool).await?;
        for lane in self.profiles() {
            sqlx::query(
                "INSERT INTO sender_lanes(chain,sender) VALUES($1,$2) ON CONFLICT DO NOTHING",
            )
            .bind(lane.chain.to_string())
            .bind(lane.address.to_string())
            .execute(&pool)
            .await?;
        }

        let lanes = self
            .0
            .into_iter()
            .map(|lane| RestoredLane {
                pool: pool.clone(),
                config: sync::Arc::new(lane),
            })
            .collect();
        Ok(RestoredLanes { pool, lanes })
    }
}

impl RestoredLanes {
    /// Use the same database for admission and recovery.
    pub(crate) fn pool(&self) -> &sqlx::PgPool {
        &self.pool
    }

    /// Enumerate exactly the restored chain and sender pairs.
    pub(crate) fn lanes(&self) -> &[RestoredLane] {
        &self.lanes
    }

    /// Return the HTTP router and bound workers for a caller driving the passes manually.
    pub fn into_parts(self) -> (axum::Router, Vec<RestoredLane>) {
        let lanes = self.lanes.clone();
        (crate::api::router(self), lanes)
    }

    /// Launch each restored lane under one supervisor.
    ///
    /// # Panics
    /// Panics outside a Tokio runtime.
    pub fn start(self) -> Running {
        let (app, lanes) = self.into_parts();
        let mut workers = tokio::task::JoinSet::new();
        for lane in lanes {
            workers.spawn(lane.run());
        }
        Running { app, workers }
    }
}

/// Own the worker tasks for the lifetime of the HTTP service.
#[must_use = "dropping the running service stops its workers"]
pub struct Running {
    app: axum::Router,
    workers: tokio::task::JoinSet<()>,
}

impl Running {
    /// Serve requests until shutdown, a listener failure or a worker exit.
    ///
    /// # Errors
    /// Reports an unexpected worker exit, listener failure or signal handling error.
    pub async fn serve(mut self, listener: tokio::net::TcpListener) -> eyre::Result<()> {
        tokio::select! {
            result = axum::serve(listener, self.app).into_future() => result.wrap_err("HTTP listener stopped"),
            _ = self.workers.join_next() => Err(eyre::eyre!("lane worker stopped")),
            result = tokio::signal::ctrl_c() => result.wrap_err("signal handler failed"),
        }
    }
}
