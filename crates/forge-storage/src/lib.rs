//! PostgreSQL persistence for Forge Scheduler.

use forge_core::{Job, JobId, JobState};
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
                max_attempts, result, last_error
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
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
            SET state = CASE WHEN attempts < max_attempts THEN 'pending' ELSE 'failed' END,
                last_error = COALESCE(last_error, 'worker lease expired'),
                available_at = NOW(),
                lease_token = NULL,
                lease_expires_at = NULL,
                finished_at = CASE WHEN attempts < max_attempts THEN NULL ELSE NOW() END,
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
    ) -> Result<(), StorageError> {
        let affected = sqlx::query(
            r#"
            UPDATE jobs
            SET lease_expires_at = NOW() + ($3 * INTERVAL '1 second'),
                updated_at = NOW()
            WHERE id = $1 AND state = 'running'
              AND lease_token = $2 AND lease_expires_at > NOW()
            "#,
        )
        .bind(id)
        .bind(lease_token)
        .bind(lease_duration.as_secs_f64())
        .execute(&self.pool)
        .await?
        .rows_affected();
        if affected == 0 {
            return Err(StorageError::LeaseLost(id));
        }
        Ok(())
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
            SET state = CASE WHEN attempts < max_attempts THEN 'pending' ELSE 'failed' END,
                last_error = $3,
                available_at = CASE
                    WHEN attempts < max_attempts
                    THEN NOW() + ($4 * INTERVAL '1 second')
                    ELSE available_at
                END,
                finished_at = CASE WHEN attempts < max_attempts THEN NULL ELSE NOW() END,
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
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serializes_every_job_state_for_storage() {
        assert_eq!(state_to_str(JobState::Pending), "pending");
        assert_eq!(state_to_str(JobState::Running), "running");
        assert_eq!(state_to_str(JobState::Succeeded), "succeeded");
        assert_eq!(state_to_str(JobState::Failed), "failed");
        assert_eq!(state_to_str(JobState::Cancelled), "cancelled");
    }

    #[tokio::test]
    async fn concurrent_claims_never_return_the_same_job() {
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
        })
        .unwrap();
        let second = Job::from_new(forge_core::NewJob {
            job_type: "echo".to_owned(),
            payload: serde_json::json!({"claim_test": 2}),
            priority: i16::MAX,
            max_attempts: 1,
        })
        .unwrap();
        let low_priority = Job::from_new(forge_core::NewJob {
            job_type: "echo".to_owned(),
            payload: serde_json::json!({"claim_test": "low"}),
            priority: i16::MIN,
            max_attempts: 1,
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
        let fresh_claim = repository
            .claim_next(Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fresh_claim.job.id, recovery_job.id);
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
    }
}
