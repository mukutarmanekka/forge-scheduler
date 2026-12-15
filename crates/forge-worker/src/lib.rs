//! PostgreSQL-backed job claiming and concurrent execution.

use async_trait::async_trait;
use forge_storage::PgJobRepository;
use serde_json::Value;
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::{task::JoinSet, time::sleep};
use tracing::{error, info, warn};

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

/// Starts independent polling loops. Multiple processes can call this function
/// against the same database; row-level locks coordinate their claims.
pub async fn run_workers(
    repository: PgJobRepository,
    worker_count: usize,
    handlers: HandlerRegistry,
) {
    let mut workers = JoinSet::new();
    for worker_id in 0..worker_count.max(1) {
        let repository = repository.clone();
        let handlers = handlers.clone();
        workers.spawn(async move {
            worker_loop(worker_id, repository, handlers).await;
        });
    }

    while let Some(result) = workers.join_next().await {
        if let Err(error) = result {
            error!(%error, "worker task exited unexpectedly");
        }
    }
}

async fn worker_loop(worker_id: usize, repository: PgJobRepository, handlers: HandlerRegistry) {
    info!(worker_id, "database polling worker started");
    loop {
        let job = match repository.claim_next().await {
            Ok(Some(job)) => job,
            Ok(None) => {
                sleep(Duration::from_millis(250)).await;
                continue;
            }
            Err(error) => {
                error!(worker_id, %error, "failed to claim job");
                sleep(Duration::from_secs(1)).await;
                continue;
            }
        };

        info!(worker_id, job_id = %job.id, job_type = %job.job_type, attempt = job.attempts, "claimed job");
        match handlers.execute(&job.job_type, job.payload).await {
            Ok(result) => {
                if let Err(error) = repository.mark_succeeded(job.id, result).await {
                    error!(worker_id, job_id = %job.id, %error, "failed to persist job result");
                } else {
                    info!(worker_id, job_id = %job.id, "job completed");
                }
            }
            Err(message) => {
                warn!(worker_id, job_id = %job.id, error = %message, "job execution failed");
                if let Err(error) = repository.mark_failed(job.id, &message).await {
                    error!(worker_id, job_id = %job.id, %error, "failed to persist job failure");
                }
            }
        }
    }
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
}
