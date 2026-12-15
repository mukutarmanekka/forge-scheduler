//! In-memory job dispatch and concurrent worker execution.

use std::{collections::HashMap, sync::Arc, time::Duration};

use async_trait::async_trait;
use forge_core::{Job, JobId, JobState};
use serde_json::Value;
use tokio::sync::{Mutex, RwLock, mpsc, watch};
use tracing::{error, info, warn};

#[derive(Clone, Default)]
pub struct JobStore {
    jobs: Arc<RwLock<HashMap<JobId, Job>>>,
}

impl JobStore {
    pub async fn insert(&self, job: Job) {
        self.jobs.write().await.insert(job.id, job);
    }

    pub async fn get(&self, id: JobId) -> Option<Job> {
        self.jobs.read().await.get(&id).cloned()
    }

    pub async fn list(&self) -> Vec<Job> {
        let mut jobs: Vec<_> = self.jobs.read().await.values().cloned().collect();
        jobs.sort_by_key(|job| job.id);
        jobs
    }

    pub async fn remove(&self, id: JobId) {
        self.jobs.write().await.remove(&id);
    }

    async fn mark_running(&self, id: JobId) -> Option<Job> {
        let mut jobs = self.jobs.write().await;
        let job = jobs.get_mut(&id)?;
        if job.state != JobState::Pending {
            return None;
        }
        job.state = JobState::Running;
        job.attempts += 1;
        Some(job.clone())
    }

    async fn mark_succeeded(&self, id: JobId, result: Value) {
        if let Some(job) = self.jobs.write().await.get_mut(&id) {
            if job.state == JobState::Running {
                job.result = Some(result);
                job.last_error = None;
                job.state = JobState::Succeeded;
            }
        }
    }

    async fn mark_failed(&self, id: JobId, message: String) {
        if let Some(job) = self.jobs.write().await.get_mut(&id) {
            if job.state == JobState::Running {
                job.last_error = Some(message);
                job.state = JobState::Failed;
            }
        }
    }
}

#[derive(Clone)]
pub struct JobQueue {
    sender: mpsc::Sender<JobId>,
    receiver: Arc<Mutex<mpsc::Receiver<JobId>>>,
}

impl JobQueue {
    pub fn new(capacity: usize) -> Self {
        let (sender, receiver) = mpsc::channel(capacity.max(1));
        Self {
            sender,
            receiver: Arc::new(Mutex::new(receiver)),
        }
    }

    pub async fn enqueue(&self, id: JobId) -> Result<(), JobId> {
        self.sender.send(id).await.map_err(|error| error.0)
    }
}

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
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        Ok(serde_json::json!({ "delayed_ms": delay_ms }))
    }
}

pub struct WorkerPool {
    shutdown: watch::Sender<bool>,
}

impl WorkerPool {
    pub fn start(
        worker_count: usize,
        store: JobStore,
        queue: JobQueue,
        handlers: HandlerRegistry,
    ) -> Self {
        let (shutdown, shutdown_rx) = watch::channel(false);
        for worker_id in 0..worker_count.max(1) {
            let store = store.clone();
            let queue = queue.clone();
            let handlers = handlers.clone();
            let shutdown_rx = shutdown_rx.clone();

            tokio::spawn(async move {
                worker_loop(worker_id, store, queue, handlers, shutdown_rx).await;
            });
        }

        info!(workers = worker_count.max(1), "worker pool started");
        Self { shutdown }
    }

    pub fn shutdown(&self) {
        let _ = self.shutdown.send(true);
    }
}

async fn worker_loop(
    worker_id: usize,
    store: JobStore,
    queue: JobQueue,
    handlers: HandlerRegistry,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        let next_job = {
            let mut receiver = queue.receiver.lock().await;
            tokio::select! {
                biased;
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        return;
                    }
                    continue;
                }
                job = receiver.recv() => job,
            }
        };

        let Some(job_id) = next_job else {
            return;
        };
        let Some(job) = store.mark_running(job_id).await else {
            warn!(%job_id, worker_id, "skipping missing or non-pending job");
            continue;
        };

        info!(%job_id, worker_id, job_type = %job.job_type, "executing job");
        match handlers.execute(&job.job_type, job.payload).await {
            Ok(result) => {
                store.mark_succeeded(job_id, result).await;
                info!(%job_id, worker_id, "job completed");
            }
            Err(message) => {
                error!(%job_id, worker_id, error = %message, "job failed");
                store.mark_failed(job_id, message).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use forge_core::{Job, NewJob};
    use tokio::time::{Duration, timeout};

    fn new_job(job_type: &str, payload: Value) -> Job {
        Job::from_new(NewJob {
            job_type: job_type.to_owned(),
            payload,
            priority: 0,
            max_attempts: 1,
        })
        .expect("valid test job")
    }

    #[tokio::test]
    async fn worker_executes_echo_job_and_persists_result() {
        let store = JobStore::default();
        let queue = JobQueue::new(8);
        let job = new_job("echo", serde_json::json!({"message": "hello"}));
        let id = job.id;
        store.insert(job).await;

        let pool = WorkerPool::start(
            2,
            store.clone(),
            queue.clone(),
            HandlerRegistry::with_builtins(),
        );
        queue.enqueue(id).await.expect("queue accepts job");

        let completed = timeout(Duration::from_secs(2), async {
            loop {
                if let Some(job) = store.get(id).await {
                    if job.state == JobState::Succeeded {
                        break job;
                    }
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("job completes before timeout");

        assert_eq!(completed.attempts, 1);
        assert_eq!(
            completed.result,
            Some(serde_json::json!({"message": "hello"}))
        );
        pool.shutdown();
    }

    #[tokio::test]
    async fn unknown_job_type_is_marked_failed() {
        let store = JobStore::default();
        let queue = JobQueue::new(8);
        let job = new_job("unknown", serde_json::json!({}));
        let id = job.id;
        store.insert(job).await;

        let pool = WorkerPool::start(
            1,
            store.clone(),
            queue.clone(),
            HandlerRegistry::with_builtins(),
        );
        queue.enqueue(id).await.expect("queue accepts job");

        let failed = timeout(Duration::from_secs(2), async {
            loop {
                if let Some(job) = store.get(id).await {
                    if job.state == JobState::Failed {
                        break job;
                    }
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("job fails before timeout");

        assert!(failed.last_error.unwrap().contains("no handler registered"));
        pool.shutdown();
    }

    #[tokio::test]
    async fn worker_pool_processes_multiple_jobs() {
        let store = JobStore::default();
        let queue = JobQueue::new(16);
        let mut ids = Vec::new();

        for _ in 0..6 {
            let job = new_job("echo", serde_json::json!({"ok": true}));
            ids.push(job.id);
            store.insert(job).await;
        }

        let pool = WorkerPool::start(
            3,
            store.clone(),
            queue.clone(),
            HandlerRegistry::with_builtins(),
        );
        for id in &ids {
            queue.enqueue(*id).await.expect("queue accepts job");
        }

        timeout(Duration::from_secs(2), async {
            loop {
                let completed = store
                    .list()
                    .await
                    .iter()
                    .filter(|job| job.state == JobState::Succeeded)
                    .count();
                if completed == ids.len() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("all jobs complete");

        pool.shutdown();
    }

    #[tokio::test]
    async fn worker_pool_runs_delay_jobs_concurrently() {
        let store = JobStore::default();
        let queue = JobQueue::new(8);
        let mut ids = Vec::new();

        for _ in 0..3 {
            let job = new_job("delay", serde_json::json!({"delay_ms": 200}));
            ids.push(job.id);
            store.insert(job).await;
        }

        let pool = WorkerPool::start(
            3,
            store.clone(),
            queue.clone(),
            HandlerRegistry::with_builtins(),
        );
        let started = tokio::time::Instant::now();
        for id in &ids {
            queue.enqueue(*id).await.expect("queue accepts job");
        }

        timeout(Duration::from_secs(2), async {
            loop {
                let completed = store
                    .list()
                    .await
                    .iter()
                    .filter(|job| job.state == JobState::Succeeded)
                    .count();
                if completed == ids.len() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("all delay jobs complete");

        assert!(
            started.elapsed() < Duration::from_millis(500),
            "three 200ms jobs should overlap across three workers"
        );
        pool.shutdown();
    }
}
