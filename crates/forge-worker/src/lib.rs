//! PostgreSQL-backed job claiming, lease renewal, retries, and graceful shutdown.

use async_trait::async_trait;
use forge_storage::{LeasedJob, PgJobRepository};
use serde_json::Value;
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::{
    sync::watch,
    task::JoinSet,
    time::{MissedTickBehavior, interval, sleep},
};
use tracing::{Instrument, error, info, info_span, warn};
use uuid::Uuid;

const LEASE_DURATION: Duration = Duration::from_secs(30);
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(2);
const RECOVERY_INTERVAL: Duration = Duration::from_secs(2);
const MAX_RETRY_DELAY: u64 = 300;

#[async_trait]
pub trait JobHandler: Send + Sync + 'static {
    async fn execute(&self, payload: Value) -> Result<Value, String>;
}

#[derive(Clone, Default)]
pub struct HandlerRegistry {
    handlers: HashMap<String, Arc<dyn JobHandler>>,
}

impl HandlerRegistry {
    pub fn with_builtins() -> Self {
        let mut registry = Self::default();
        registry.register("echo", EchoHandler);
        registry.register("delay", DelayHandler);
        registry
    }

    pub fn register<H>(&mut self, job_type: impl Into<String>, handler: H)
    where
        H: JobHandler,
    {
        self.handlers.insert(job_type.into(), Arc::new(handler));
    }

    pub async fn execute(&self, job_type: &str, payload: Value) -> Result<Value, String> {
        let handler = self
            .handlers
            .get(job_type)
            .ok_or_else(|| format!("no handler registered for job type '{job_type}'"))?;
        handler.execute(payload).await
    }
}

struct EchoHandler;

#[async_trait]
impl JobHandler for EchoHandler {
    async fn execute(&self, payload: Value) -> Result<Value, String> {
        Ok(payload)
    }
}

struct DelayHandler;

#[async_trait]
impl JobHandler for DelayHandler {
    async fn execute(&self, payload: Value) -> Result<Value, String> {
        let delay_ms = payload
            .get("delay_ms")
            .and_then(Value::as_u64)
            .ok_or_else(|| "delay job requires an unsigned 'delay_ms' field".to_owned())?
            .min(30_000);
        sleep(Duration::from_millis(delay_ms)).await;
        Ok(serde_json::json!({ "delayed_ms": delay_ms }))
    }
}

/// Starts worker loops. On shutdown, workers stop claiming new jobs and finish
/// their current handler before exiting.
pub async fn run_workers(
    repository: PgJobRepository,
    worker_count: usize,
    handlers: HandlerRegistry,
    shutdown: watch::Receiver<bool>,
) {
    let mut workers = JoinSet::new();
    for worker_id in 0..worker_count.max(1) {
        let repository = repository.clone();
        let handlers = handlers.clone();
        let shutdown = shutdown.clone();
        let worker_instance_id = Uuid::new_v4();
        let span = info_span!("worker_loop", worker_id, worker_instance_id = %worker_instance_id);
        workers.spawn(
            worker_loop(
                worker_id,
                worker_instance_id,
                repository,
                handlers,
                shutdown,
            )
            .instrument(span),
        );
    }

    while let Some(result) = workers.join_next().await {
        if let Err(error) = result {
            error!(%error, "worker task exited unexpectedly");
        }
    }
}

async fn worker_loop(
    worker_id: usize,
    worker_instance_id: Uuid,
    repository: PgJobRepository,
    handlers: HandlerRegistry,
    mut shutdown: watch::Receiver<bool>,
) {
    let hostname = std::env::var("HOSTNAME").unwrap_or_else(|_| "unknown-host".to_owned());
    if let Err(error) = repository
        .register_worker(worker_instance_id, &hostname)
        .await
    {
        error!(worker_id, %error, "failed to register worker instance");
        return;
    }
    info!(worker_id, worker_instance_id = %worker_instance_id, hostname, "database polling worker started");
    let mut recovery = interval(RECOVERY_INTERVAL);
    recovery.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut worker_heartbeat = interval(Duration::from_secs(5));
    worker_heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);

    loop {
        if *shutdown.borrow() {
            info!(worker_id, "worker stopped accepting new jobs");
            break;
        }

        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    info!(worker_id, "worker shutdown requested");
                    break;
                }
            }
            _ = recovery.tick() => {
                if let Err(error) = repository.recover_expired_jobs().await {
                    error!(worker_id, %error, "failed to recover expired job leases");
                }
            }
            _ = worker_heartbeat.tick() => {
                if let Err(error) = repository.heartbeat_worker(worker_instance_id, None).await {
                    warn!(worker_id, %error, "failed to update worker heartbeat");
                }
            }
            _ = sleep(Duration::from_millis(250)) => {
                match repository.claim_next(LEASE_DURATION).await {
                    Ok(Some(leased)) => {
                        let job = &leased.job;
                        info!(worker_id, job_id = %job.id, job_type = %job.job_type, attempt = job.attempts, "claimed job");
                        if let Err(error) = repository.heartbeat_worker(worker_instance_id, Some(job.id)).await {
                            warn!(worker_id, job_id = %job.id, %error, "failed to publish active job");
                        }
                        let span = info_span!("job_execution", job_id = %job.id, job_type = %job.job_type, attempt = job.attempts);
                        execute_leased_job(worker_id, worker_instance_id, leased, &repository, &handlers)
                            .instrument(span)
                            .await;
                    }
                    Ok(None) => {}
                    Err(error) => {
                        error!(worker_id, %error, "failed to claim job");
                        sleep(Duration::from_secs(1)).await;
                    }
                }
            }
        }
    }
    if let Err(error) = repository.unregister_worker(worker_instance_id).await {
        warn!(worker_id, %error, "failed to unregister worker instance");
    }
}

async fn execute_leased_job(
    worker_id: usize,
    worker_instance_id: Uuid,
    leased: LeasedJob,
    repository: &PgJobRepository,
    handlers: &HandlerRegistry,
) {
    let job_id = leased.job.id;
    let lease_token = leased.lease_token;
    let attempt = leased.job.attempts;
    let job_type = leased.job.job_type.clone();
    let payload = leased.job.payload;
    let handler = handlers.execute(&job_type, payload);
    tokio::pin!(handler);

    let mut heartbeat = interval(HEARTBEAT_INTERVAL);
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
    heartbeat.tick().await;

    let outcome = loop {
        tokio::select! {
            result = &mut handler => break Some(result),
            _ = heartbeat.tick() => {
                match repository.renew_lease(job_id, lease_token, LEASE_DURATION).await {
                    Ok(true) => {
                        if let Err(error) = repository.mark_cancelled(job_id, lease_token).await {
                            warn!(worker_id, job_id = %job_id, %error, "could not finalize cancellation");
                        } else {
                            info!(worker_id, job_id = %job_id, "job cancellation acknowledged");
                        }
                        break None;
                    }
                    Ok(false) => {
                        if let Err(error) = repository.heartbeat_worker(worker_instance_id, Some(job_id)).await {
                            warn!(worker_id, job_id = %job_id, %error, "failed to update active worker heartbeat");
                        }
                    }
                    Err(error) => {
                        warn!(worker_id, job_id = %job_id, %error, "lease lost; abandoning handler result");
                        break None;
                    }
                }
            }
        }
    };

    if let Err(error) = repository.heartbeat_worker(worker_instance_id, None).await {
        warn!(worker_id, job_id = %job_id, %error, "failed to clear active worker job");
    }

    let Some(outcome) = outcome else {
        return;
    };

    match outcome {
        Ok(result) => {
            if let Err(error) = repository.mark_succeeded(job_id, lease_token, result).await {
                if let Err(cancel_error) = repository.mark_cancelled(job_id, lease_token).await {
                    warn!(worker_id, job_id = %job_id, %error, %cancel_error, "could not persist completion");
                } else {
                    info!(worker_id, job_id = %job_id, "job cancellation acknowledged");
                }
            } else {
                info!(worker_id, job_id = %job_id, "job completed");
            }
        }
        Err(message) => {
            let retry_delay = retry_delay(attempt);
            warn!(worker_id, job_id = %job_id, error = %message, retry_seconds = retry_delay.as_secs(), "job execution failed");
            if let Err(error) = repository
                .mark_failed(job_id, lease_token, &message, retry_delay)
                .await
            {
                warn!(worker_id, job_id = %job_id, %error, "could not persist job failure");
            }
        }
    }
}

fn retry_delay(attempt: u32) -> Duration {
    let exponent = attempt.saturating_sub(1).min(9);
    Duration::from_secs(2_u64.saturating_pow(exponent).min(MAX_RETRY_DELAY))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn echo_handler_returns_payload() {
        let registry = HandlerRegistry::with_builtins();
        let payload = serde_json::json!({"message": "hello"});
        assert_eq!(
            registry.execute("echo", payload.clone()).await.unwrap(),
            payload
        );
    }

    #[tokio::test]
    async fn unknown_handler_returns_clear_error() {
        let registry = HandlerRegistry::with_builtins();
        let error = registry
            .execute("missing", serde_json::json!({}))
            .await
            .unwrap_err();
        assert!(error.contains("no handler registered"));
    }

    #[test]
    fn retry_delay_grows_exponentially_and_is_capped() {
        assert_eq!(retry_delay(1), Duration::from_secs(1));
        assert_eq!(retry_delay(2), Duration::from_secs(2));
        assert_eq!(retry_delay(3), Duration::from_secs(4));
        assert_eq!(retry_delay(20), Duration::from_secs(MAX_RETRY_DELAY));
    }
}
