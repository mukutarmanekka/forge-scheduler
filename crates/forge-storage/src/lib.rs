//! PostgreSQL persistence for Forge Scheduler.

use chrono::{DateTime, Utc};
use forge_core::{Job, JobId, JobState};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{
    PgPool, Row,
    postgres::{PgPoolOptions, PgRow},
};
use std::time::Duration;
use thiserror::Error;
use uuid::Uuid;

static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

#[derive(Clone)]
pub struct PgJobRepository {
    pool: PgPool,
}

/// A job claimed by one worker. The token fences off stale workers after recovery.
#[derive(Debug, Clone)]
pub struct LeasedJob {
    pub job: Job,
    pub lease_token: Uuid,
}

/// Point-in-time queue and execution statistics.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobMetrics {
    pub pending: i64,
    pub running: i64,
    pub succeeded: i64,
    pub failed: i64,
    pub cancelled: i64,
    pub oldest_pending_seconds: Option<f64>,
    pub average_execution_seconds: Option<f64>,
}

/// Last known state of a worker process.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerInfo {
    pub id: Uuid,
    pub hostname: String,
    pub started_at: DateTime<Utc>,
    pub last_seen_at: DateTime<Utc>,
    pub active_job_id: Option<JobId>,
    pub is_alive: bool,
}

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("database operation failed: {0}")]
    Database(#[from] sqlx::Error),
    #[error("database migration failed: {0}")]
    Migration(#[from] sqlx::migrate::MigrateError),
    #[error("stored job contains an invalid state: {0}")]
    InvalidState(String),
    #[error("job lease is no longer owned by this worker: {0}")]
    LeaseLost(JobId),
}

impl PgJobRepository {
    pub async fn connect(database_url: &str) -> Result<Self, StorageError> {
        let pool = PgPoolOptions::new()
            .max_connections(10)
            .acquire_timeout(Duration::from_secs(5))
            .connect(database_url)
            .await?;
        Ok(Self { pool })
    }

    pub fn connect_lazy(database_url: &str) -> Result<Self, sqlx::Error> {
        let pool = PgPoolOptions::new()
            .max_connections(5)
            .connect_lazy(database_url)?;
        Ok(Self { pool })
    }

    pub async fn migrate(&self) -> Result<(), StorageError> {
        MIGRATOR.run(&self.pool).await?;
        Ok(())
    }

    pub async fn insert(&self, job: &Job) -> Result<(), StorageError> {
        sqlx::query(
            r#"
            INSERT INTO jobs (
                id, job_type, payload, priority, state, attempts,
                max_attempts, result, last_error, scheduled_at, available_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, COALESCE($10, NOW()))
            "#,
        )
        .bind(job.id)
        .bind(&job.job_type)
        .bind(&job.payload)
        .bind(job.priority)
        .bind(state_to_str(job.state))
        .bind(job.attempts as i32)
        .bind(job.max_attempts as i32)
        .bind(&job.result)
        .bind(&job.last_error)
        .bind(job.scheduled_at)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn get(&self, id: JobId) -> Result<Option<Job>, StorageError> {
        let row = sqlx::query("SELECT * FROM jobs WHERE id = $1")
            .bind(id)
            .fetch_optional(&self.pool)
            .await?;
        row.map(row_to_job).transpose()
    }

    pub async fn list(&self) -> Result<Vec<Job>, StorageError> {
        let rows = sqlx::query("SELECT * FROM jobs ORDER BY created_at DESC LIMIT 500")
            .fetch_all(&self.pool)
            .await?;
        rows.into_iter().map(row_to_job).collect()
    }

    /// Requeues expired leases, or permanently fails jobs with no attempts left.
    pub async fn recover_expired_jobs(&self) -> Result<u64, StorageError> {
        let result = sqlx::query(
            r#"
            UPDATE jobs
            SET state = CASE
                    WHEN cancel_requested THEN 'cancelled'
                    WHEN attempts < max_attempts THEN 'pending'
                    ELSE 'failed'
                END,
                last_error = CASE
                    WHEN cancel_requested THEN COALESCE(last_error, 'job cancelled')
                    ELSE COALESCE(last_error, 'worker lease expired')
                END,
                available_at = NOW(),
                lease_token = NULL,
                lease_expires_at = NULL,
                finished_at = CASE
                    WHEN cancel_requested THEN NOW()
                    WHEN attempts < max_attempts THEN NULL
                    ELSE NOW()
                END,
                cancel_requested = FALSE,
                updated_at = NOW()
            WHERE state = 'running' AND lease_expires_at <= NOW()
            "#,
        )
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected())
    }

    /// Claims one available job. SKIP LOCKED coordinates independent worker processes.
    pub async fn claim_next(
        &self,
        lease_duration: Duration,
    ) -> Result<Option<LeasedJob>, StorageError> {
        let mut transaction = self.pool.begin().await?;
        let row = sqlx::query(
            r#"
            SELECT id
            FROM jobs
            WHERE state = 'pending'
              AND available_at <= NOW()
              AND attempts < max_attempts
            ORDER BY priority DESC, created_at ASC
            FOR UPDATE SKIP LOCKED
            LIMIT 1
            "#,
        )
        .fetch_optional(&mut *transaction)
        .await?;

        let Some(row) = row else {
            transaction.commit().await?;
            return Ok(None);
        };

        let id: JobId = row.try_get("id")?;
        let lease_token = Uuid::new_v4();
        let claimed = sqlx::query(
            r#"
            UPDATE jobs
            SET state = 'running',
                attempts = attempts + 1,
                started_at = NOW(),
                finished_at = NULL,
                lease_token = $2,
                lease_expires_at = NOW() + ($3 * INTERVAL '1 second'),
                updated_at = NOW()
            WHERE id = $1
            RETURNING *
            "#,
        )
        .bind(id)
        .bind(lease_token)
        .bind(lease_duration.as_secs_f64())
        .fetch_one(&mut *transaction)
        .await?;

        transaction.commit().await?;
        Ok(Some(LeasedJob {
            job: row_to_job(claimed)?,
            lease_token,
        }))
    }

    pub async fn renew_lease(
        &self,
        id: JobId,
        lease_token: Uuid,
        lease_duration: Duration,
    ) -> Result<bool, StorageError> {
        let row = sqlx::query(
            r#"
            UPDATE jobs
            SET lease_expires_at = NOW() + ($3 * INTERVAL '1 second'),
                updated_at = NOW()
            WHERE id = $1 AND state = 'running'
              AND lease_token = $2 AND lease_expires_at > NOW()
            RETURNING cancel_requested
            "#,
        )
        .bind(id)
        .bind(lease_token)
        .bind(lease_duration.as_secs_f64())
        .fetch_optional(&self.pool)
        .await?;
        row.map(|row| row.try_get("cancel_requested"))
            .transpose()?
            .ok_or(StorageError::LeaseLost(id))
    }

    pub async fn mark_succeeded(
        &self,
        id: JobId,
        lease_token: Uuid,
        result: Value,
    ) -> Result<(), StorageError> {
        let affected = sqlx::query(
            r#"
            UPDATE jobs
            SET state = 'succeeded', result = $3, last_error = NULL,
                finished_at = NOW(), updated_at = NOW(),
                lease_token = NULL, lease_expires_at = NULL
            WHERE id = $1 AND state = 'running'
              AND lease_token = $2 AND lease_expires_at > NOW()
              AND cancel_requested = FALSE
            "#,
        )
        .bind(id)
        .bind(lease_token)
        .bind(result)
        .execute(&self.pool)
        .await?
        .rows_affected();
        if affected == 0 {
            return Err(StorageError::LeaseLost(id));
        }
        Ok(())
    }

    /// Failed attempts are rescheduled with caller-provided exponential backoff.
    pub async fn mark_failed(
        &self,
        id: JobId,
        lease_token: Uuid,
        message: &str,
        retry_delay: Duration,
    ) -> Result<(), StorageError> {
        let affected = sqlx::query(
            r#"
            UPDATE jobs
            SET state = CASE
                    WHEN cancel_requested THEN 'cancelled'
                    WHEN attempts < max_attempts THEN 'pending'
                    ELSE 'failed'
                END,
                last_error = $3,
                available_at = CASE
                    WHEN attempts < max_attempts
                    THEN NOW() + ($4 * INTERVAL '1 second')
                    ELSE available_at
                END,
                finished_at = CASE
                    WHEN cancel_requested THEN NOW()
                    WHEN attempts < max_attempts THEN NULL
                    ELSE NOW()
                END,
                cancel_requested = FALSE,
                updated_at = NOW(), lease_token = NULL, lease_expires_at = NULL
            WHERE id = $1 AND state = 'running'
              AND lease_token = $2 AND lease_expires_at > NOW()
            "#,
        )
        .bind(id)
        .bind(lease_token)
        .bind(message)
        .bind(retry_delay.as_secs_f64())
        .execute(&self.pool)
        .await?
        .rows_affected();
        if affected == 0 {
            return Err(StorageError::LeaseLost(id));
        }
        Ok(())
    }

    /// Cancel a pending job immediately or request cooperative cancellation of a running job.
    pub async fn cancel(&self, id: JobId) -> Result<Option<Job>, StorageError> {
        let row = sqlx::query(
            r#"
            UPDATE jobs
            SET state = CASE WHEN state = 'pending' THEN 'cancelled' ELSE state END,
                cancel_requested = CASE WHEN state = 'running' THEN TRUE ELSE cancel_requested END,
                finished_at = CASE WHEN state = 'pending' THEN NOW() ELSE finished_at END,
                updated_at = NOW()
            WHERE id = $1 AND state IN ('pending', 'running')
            RETURNING *
            "#,
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;

        match row {
            Some(row) => Ok(Some(row_to_job(row)?)),
            None => self.get(id).await,
        }
    }

    /// Finalizes a running job after its handler observes a cancellation request.
    pub async fn mark_cancelled(&self, id: JobId, lease_token: Uuid) -> Result<(), StorageError> {
        let affected = sqlx::query(
            r#"
            UPDATE jobs
            SET state = 'cancelled', cancel_requested = FALSE,
                finished_at = NOW(), updated_at = NOW(),
                lease_token = NULL, lease_expires_at = NULL
            WHERE id = $1 AND state = 'running'
              AND lease_token = $2 AND lease_expires_at > NOW()
              AND cancel_requested = TRUE
            "#,
        )
        .bind(id)
        .bind(lease_token)
        .execute(&self.pool)
        .await?
        .rows_affected();
        if affected == 0 {
            return Err(StorageError::LeaseLost(id));
        }
        Ok(())
    }

    pub async fn register_worker(&self, id: Uuid, hostname: &str) -> Result<(), StorageError> {
        sqlx::query(
            "INSERT INTO worker_instances (id, hostname) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET hostname = EXCLUDED.hostname, last_seen_at = NOW()",
        )
        .bind(id)
        .bind(hostname)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn heartbeat_worker(
        &self,
        id: Uuid,
        active_job_id: Option<JobId>,
    ) -> Result<(), StorageError> {
        sqlx::query(
            "UPDATE worker_instances SET last_seen_at = NOW(), active_job_id = $2 WHERE id = $1",
        )
        .bind(id)
        .bind(active_job_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn unregister_worker(&self, id: Uuid) -> Result<(), StorageError> {
        sqlx::query("DELETE FROM worker_instances WHERE id = $1")
            .bind(id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn list_workers(&self) -> Result<Vec<WorkerInfo>, StorageError> {
        let rows = sqlx::query(
            r#"
            SELECT id, hostname, started_at, last_seen_at, active_job_id,
                   last_seen_at >= NOW() - INTERVAL '15 seconds' AS is_alive
            FROM worker_instances
            ORDER BY started_at ASC
            "#,
        )
        .fetch_all(&self.pool)
        .await?;

        rows.into_iter()
            .map(|row| {
                Ok(WorkerInfo {
                    id: row.try_get("id")?,
                    hostname: row.try_get("hostname")?,
                    started_at: row.try_get("started_at")?,
                    last_seen_at: row.try_get("last_seen_at")?,
                    active_job_id: row.try_get("active_job_id")?,
                    is_alive: row.try_get("is_alive")?,
                })
            })
            .collect()
    }

    pub async fn metrics(&self) -> Result<JobMetrics, StorageError> {
        let row = sqlx::query(
            r#"
            SELECT
                COUNT(*) FILTER (WHERE state = 'pending') AS pending,
                COUNT(*) FILTER (WHERE state = 'running') AS running,
                COUNT(*) FILTER (WHERE state = 'succeeded') AS succeeded,
                COUNT(*) FILTER (WHERE state = 'failed') AS failed,
                COUNT(*) FILTER (WHERE state = 'cancelled') AS cancelled,
                (EXTRACT(EPOCH FROM (NOW() - MIN(created_at) FILTER (WHERE state = 'pending' AND available_at <= NOW()))))::DOUBLE PRECISION
                    AS oldest_pending_seconds,
                (AVG(EXTRACT(EPOCH FROM (finished_at - started_at)))
                    FILTER (WHERE started_at IS NOT NULL AND finished_at IS NOT NULL))::DOUBLE PRECISION
                    AS average_execution_seconds
            FROM jobs
            "#,
        )
        .fetch_one(&self.pool)
        .await?;

        Ok(JobMetrics {
            pending: row.try_get("pending")?,
            running: row.try_get("running")?,
            succeeded: row.try_get("succeeded")?,
            failed: row.try_get("failed")?,
            cancelled: row.try_get("cancelled")?,
            oldest_pending_seconds: row.try_get("oldest_pending_seconds")?,
            average_execution_seconds: row.try_get("average_execution_seconds")?,
        })
    }

    pub async fn ping(&self) -> Result<(), StorageError> {
        sqlx::query("SELECT 1").execute(&self.pool).await?;
        Ok(())
    }
}

fn state_to_str(state: JobState) -> &'static str {
    match state {
        JobState::Pending => "pending",
        JobState::Running => "running",
        JobState::Succeeded => "succeeded",
        JobState::Failed => "failed",
        JobState::Cancelled => "cancelled",
    }
}

fn row_to_job(row: PgRow) -> Result<Job, StorageError> {
    let state: String = row.try_get("state")?;
    let state = match state.as_str() {
        "pending" => JobState::Pending,
        "running" => JobState::Running,
        "succeeded" => JobState::Succeeded,
        "failed" => JobState::Failed,
        "cancelled" => JobState::Cancelled,
        other => return Err(StorageError::InvalidState(other.to_owned())),
    };

    let attempts: i32 = row.try_get("attempts")?;
    let max_attempts: i32 = row.try_get("max_attempts")?;
    Ok(Job {
        id: row.try_get("id")?,
        job_type: row.try_get("job_type")?,
        payload: row.try_get("payload")?,
        priority: row.try_get("priority")?,
        state,
        attempts: attempts.max(0) as u32,
        max_attempts: max_attempts.max(0) as u32,
        result: row.try_get("result")?,
        last_error: row.try_get("last_error")?,
        scheduled_at: row.try_get("scheduled_at")?,
        cancel_requested: row.try_get("cancel_requested")?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    #[test]
    fn serializes_every_job_state_for_storage() {
        assert_eq!(state_to_str(JobState::Pending), "pending");
        assert_eq!(state_to_str(JobState::Running), "running");
        assert_eq!(state_to_str(JobState::Succeeded), "succeeded");
        assert_eq!(state_to_str(JobState::Failed), "failed");
        assert_eq!(state_to_str(JobState::Cancelled), "cancelled");
    }

    #[tokio::test]
    async fn postgres_reliability_and_multi_worker_contention_integration() {
        let Ok(database_url) = std::env::var("TEST_DATABASE_URL") else {
            return;
        };
        let repository = PgJobRepository::connect(&database_url).await.unwrap();
        repository.migrate().await.unwrap();

        let first = Job::from_new(forge_core::NewJob {
            job_type: "echo".to_owned(),
            payload: serde_json::json!({"claim_test": 1}),
            priority: i16::MAX,
            max_attempts: 1,
            run_at: None,
        })
        .unwrap();
        let second = Job::from_new(forge_core::NewJob {
            job_type: "echo".to_owned(),
            payload: serde_json::json!({"claim_test": 2}),
            priority: i16::MAX,
            max_attempts: 1,
            run_at: None,
        })
        .unwrap();
        let low_priority = Job::from_new(forge_core::NewJob {
            job_type: "echo".to_owned(),
            payload: serde_json::json!({"claim_test": "low"}),
            priority: i16::MIN,
            max_attempts: 1,
            run_at: None,
        })
        .unwrap();
        repository.insert(&first).await.unwrap();
        repository.insert(&second).await.unwrap();
        repository.insert(&low_priority).await.unwrap();

        let highest = repository
            .claim_next(Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        assert!([first.id, second.id].contains(&highest.job.id));

        let (claimed_a, claimed_b) = tokio::join!(
            repository.claim_next(Duration::from_secs(30)),
            repository.claim_next(Duration::from_secs(30))
        );
        let claimed_a = claimed_a.unwrap().unwrap();
        let claimed_b = claimed_b.unwrap().unwrap();
        assert_ne!(claimed_a.job.id, claimed_b.job.id);

        for leased in [highest, claimed_a, claimed_b] {
            repository
                .mark_succeeded(
                    leased.job.id,
                    leased.lease_token,
                    serde_json::json!({"ok": true}),
                )
                .await
                .unwrap();
        }

        let retry_job = Job::from_new(forge_core::NewJob {
            job_type: "echo".to_owned(),
            payload: serde_json::json!({"retry_test": true}),
            priority: i16::MAX,
            max_attempts: 2,
            run_at: None,
        })
        .unwrap();
        repository.insert(&retry_job).await.unwrap();
        let first_attempt = repository
            .claim_next(Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first_attempt.job.id, retry_job.id);
        repository
            .mark_failed(
                retry_job.id,
                first_attempt.lease_token,
                "expected test failure",
                Duration::from_secs(1),
            )
            .await
            .unwrap();
        assert!(
            repository
                .claim_next(Duration::from_secs(30))
                .await
                .unwrap()
                .is_none()
        );
        tokio::time::sleep(Duration::from_millis(1_100)).await;
        let second_attempt = repository
            .claim_next(Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(second_attempt.job.attempts, 2);
        repository
            .mark_failed(
                retry_job.id,
                second_attempt.lease_token,
                "attempt limit reached",
                Duration::ZERO,
            )
            .await
            .unwrap();
        assert_eq!(
            repository.get(retry_job.id).await.unwrap().unwrap().state,
            JobState::Failed
        );

        let recovery_job = Job::from_new(forge_core::NewJob {
            job_type: "echo".to_owned(),
            payload: serde_json::json!({"recovery_test": true}),
            priority: i16::MAX,
            max_attempts: 2,
            run_at: None,
        })
        .unwrap();
        repository.insert(&recovery_job).await.unwrap();
        let stale_claim = repository
            .claim_next(Duration::from_millis(100))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stale_claim.job.id, recovery_job.id);
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(repository.recover_expired_jobs().await.unwrap(), 1);
        let recovered_job = repository.get(recovery_job.id).await.unwrap().unwrap();
        assert_eq!(recovered_job.state, JobState::Pending);
        assert_eq!(recovered_job.attempts, 1);
        let fresh_claim = repository
            .claim_next(Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fresh_claim.job.id, recovery_job.id);
        assert_eq!(fresh_claim.job.attempts, 2);
        assert_ne!(stale_claim.lease_token, fresh_claim.lease_token);
        assert!(matches!(
            repository
                .mark_succeeded(
                    stale_claim.job.id,
                    stale_claim.lease_token,
                    serde_json::json!({"stale": true}),
                )
                .await,
            Err(StorageError::LeaseLost(id)) if id == recovery_job.id
        ));
        repository
            .mark_succeeded(
                fresh_claim.job.id,
                fresh_claim.lease_token,
                serde_json::json!({"recovered": true}),
            )
            .await
            .unwrap();

        let exhausted_job = Job::from_new(forge_core::NewJob {
            job_type: "echo".to_owned(),
            payload: serde_json::json!({"exhausted_test": true}),
            priority: i16::MAX,
            max_attempts: 1,
            run_at: None,
        })
        .unwrap();
        repository.insert(&exhausted_job).await.unwrap();
        let exhausted_claim = repository
            .claim_next(Duration::from_millis(100))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(exhausted_claim.job.id, exhausted_job.id);
        tokio::time::sleep(Duration::from_millis(150)).await;
        repository.recover_expired_jobs().await.unwrap();
        assert_eq!(
            repository
                .get(exhausted_job.id)
                .await
                .unwrap()
                .unwrap()
                .state,
            JobState::Failed
        );

        let scheduled_job = Job::from_new(forge_core::NewJob {
            job_type: "echo".to_owned(),
            payload: serde_json::json!({"scheduled_test": true}),
            priority: i16::MAX,
            max_attempts: 1,
            run_at: Some(Utc::now() + chrono::Duration::seconds(60)),
        })
        .unwrap();
        repository.insert(&scheduled_job).await.unwrap();
        assert_eq!(
            repository
                .get(scheduled_job.id)
                .await
                .unwrap()
                .unwrap()
                .scheduled_at
                .map(|time| time.timestamp_millis()),
            scheduled_job
                .scheduled_at
                .map(|time| time.timestamp_millis())
        );
        assert!(
            repository
                .claim_next(Duration::from_secs(30))
                .await
                .unwrap()
                .is_none()
        );
        let cancelled_pending = repository.cancel(scheduled_job.id).await.unwrap().unwrap();
        assert_eq!(cancelled_pending.state, JobState::Cancelled);

        let running_job = Job::from_new(forge_core::NewJob {
            job_type: "echo".to_owned(),
            payload: serde_json::json!({"running_cancel_test": true}),
            priority: i16::MAX,
            max_attempts: 1,
            run_at: None,
        })
        .unwrap();
        repository.insert(&running_job).await.unwrap();
        let running_claim = repository
            .claim_next(Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(running_claim.job.id, running_job.id);
        let cancellation_request = repository.cancel(running_job.id).await.unwrap().unwrap();
        assert_eq!(cancellation_request.state, JobState::Running);
        assert!(cancellation_request.cancel_requested);
        assert!(
            repository
                .renew_lease(
                    running_job.id,
                    running_claim.lease_token,
                    Duration::from_secs(30)
                )
                .await
                .unwrap()
        );
        repository
            .mark_cancelled(running_job.id, running_claim.lease_token)
            .await
            .unwrap();
        assert_eq!(
            repository.get(running_job.id).await.unwrap().unwrap().state,
            JobState::Cancelled
        );

        let abandoned_cancel_job = Job::from_new(forge_core::NewJob {
            job_type: "echo".to_owned(),
            payload: serde_json::json!({"cancel_recovery_test": true}),
            priority: i16::MAX,
            max_attempts: 3,
            run_at: None,
        })
        .unwrap();
        repository.insert(&abandoned_cancel_job).await.unwrap();
        let abandoned_claim = repository
            .claim_next(Duration::from_millis(100))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(abandoned_claim.job.id, abandoned_cancel_job.id);
        repository.cancel(abandoned_cancel_job.id).await.unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        repository.recover_expired_jobs().await.unwrap();
        let recovered_cancel = repository
            .get(abandoned_cancel_job.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(recovered_cancel.state, JobState::Cancelled);
        assert!(!recovered_cancel.cancel_requested);

        let worker_id = Uuid::new_v4();
        repository
            .register_worker(worker_id, "integration-test-worker")
            .await
            .unwrap();
        repository
            .heartbeat_worker(worker_id, Some(first.id))
            .await
            .unwrap();
        let workers = repository.list_workers().await.unwrap();
        let registered_worker = workers
            .iter()
            .find(|worker| worker.id == worker_id)
            .unwrap();
        assert!(registered_worker.is_alive);
        assert_eq!(registered_worker.hostname, "integration-test-worker");
        assert_eq!(registered_worker.active_job_id, Some(first.id));
        sqlx::query("UPDATE worker_instances SET last_seen_at = NOW() - INTERVAL '20 seconds' WHERE id = $1")
            .bind(worker_id)
            .execute(&repository.pool)
            .await
            .unwrap();
        let stale_worker = repository
            .list_workers()
            .await
            .unwrap()
            .into_iter()
            .find(|worker| worker.id == worker_id)
            .unwrap();
        assert!(!stale_worker.is_alive);
        repository.unregister_worker(worker_id).await.unwrap();
        assert!(
            !repository
                .list_workers()
                .await
                .unwrap()
                .iter()
                .any(|worker| worker.id == worker_id)
        );

        // Simulate independent worker loops competing for a shared queue.
        let contention_jobs = (0..64)
            .map(|index| {
                Job::from_new(forge_core::NewJob {
                    job_type: "echo".to_owned(),
                    payload: serde_json::json!({"multi_worker_contention": index}),
                    priority: 100,
                    max_attempts: 1,
                    run_at: None,
                })
                .unwrap()
            })
            .collect::<Vec<_>>();
        for job in &contention_jobs {
            repository.insert(job).await.unwrap();
        }

        let mut workers = Vec::new();
        let total_claimed = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        for _ in 0..8 {
            let repository = repository.clone();
            let total_claimed = total_claimed.clone();
            workers.push(tokio::spawn(async move {
                let mut claimed_ids = Vec::new();
                loop {
                    match repository
                        .claim_next(Duration::from_secs(30))
                        .await
                        .unwrap()
                    {
                        Some(leased) => {
                            let id = leased.job.id;
                            total_claimed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            repository
                                .mark_succeeded(
                                    id,
                                    leased.lease_token,
                                    serde_json::json!({"worker_claimed": true}),
                                )
                                .await
                                .unwrap();
                            claimed_ids.push(id);
                        }
                        None if total_claimed.load(std::sync::atomic::Ordering::SeqCst) >= 64 => {
                            break;
                        }
                        None => tokio::time::sleep(Duration::from_millis(5)).await,
                    }
                }
                claimed_ids
            }));
        }

        let mut all_claimed_ids = Vec::new();
        for worker in workers {
            all_claimed_ids.extend(worker.await.unwrap());
        }
        let unique_claimed_ids = all_claimed_ids
            .iter()
            .copied()
            .collect::<std::collections::HashSet<_>>();
        assert_eq!(all_claimed_ids.len(), contention_jobs.len());
        assert_eq!(unique_claimed_ids.len(), contention_jobs.len());
        for job in &contention_jobs {
            assert!(unique_claimed_ids.contains(&job.id));
            assert_eq!(
                repository.get(job.id).await.unwrap().unwrap().state,
                JobState::Succeeded
            );
        }

        let metrics = repository.metrics().await.unwrap();
        assert!(metrics.cancelled >= 2);
        assert_eq!(metrics.running, 0);
        assert!(metrics.succeeded >= 1);
        assert!(metrics.average_execution_seconds.is_some());
    }
}
