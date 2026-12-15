//! PostgreSQL persistence for Forge Scheduler.

use forge_core::{Job, JobId, JobState};
use serde_json::Value;
use sqlx::{
    PgPool, Row,
    postgres::{PgPoolOptions, PgRow},
};
use std::time::Duration;
use thiserror::Error;

static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

#[derive(Clone)]
pub struct PgJobRepository {
    pool: PgPool,
}

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("database operation failed: {0}")]
    Database(#[from] sqlx::Error),
    #[error("database migration failed: {0}")]
    Migration(#[from] sqlx::migrate::MigrateError),
    #[error("stored job contains an invalid state: {0}")]
    InvalidState(String),
    #[error("job is not currently running: {0}")]
    NotRunning(JobId),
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

    /// Claims one pending job in a transaction. SKIP LOCKED lets independent
    /// worker processes claim different rows without waiting on each other.
    pub async fn claim_next(&self) -> Result<Option<Job>, StorageError> {
        let mut transaction = self.pool.begin().await?;
        let row = sqlx::query(
            r#"
            SELECT id
            FROM jobs
            WHERE state = 'pending'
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
        let claimed = sqlx::query(
            r#"
            UPDATE jobs
            SET state = 'running',
                attempts = attempts + 1,
                started_at = NOW(),
                updated_at = NOW()
            WHERE id = $1
            RETURNING *
            "#,
        )
        .bind(id)
        .fetch_one(&mut *transaction)
        .await?;

        transaction.commit().await?;
        Ok(Some(row_to_job(claimed)?))
    }

    pub async fn mark_succeeded(&self, id: JobId, result: Value) -> Result<(), StorageError> {
        let affected = sqlx::query(
            r#"
            UPDATE jobs
            SET state = 'succeeded',
                result = $2,
                last_error = NULL,
                finished_at = NOW(),
                updated_at = NOW()
            WHERE id = $1 AND state = 'running'
            "#,
        )
        .bind(id)
        .bind(result)
        .execute(&self.pool)
        .await?
        .rows_affected();

        if affected == 0 {
            return Err(StorageError::NotRunning(id));
        }
        Ok(())
    }

    pub async fn mark_failed(&self, id: JobId, message: &str) -> Result<(), StorageError> {
        let affected = sqlx::query(
            r#"
            UPDATE jobs
            SET state = 'failed',
                last_error = $2,
                finished_at = NOW(),
                updated_at = NOW()
            WHERE id = $1 AND state = 'running'
            "#,
        )
        .bind(id)
        .bind(message)
        .execute(&self.pool)
        .await?
        .rows_affected();

        if affected == 0 {
            return Err(StorageError::NotRunning(id));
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
            .claim_next()
            .await
            .unwrap()
            .expect("highest-priority job is claimed first");
        assert!([first.id, second.id].contains(&highest.id));

        let (claimed_a, claimed_b) = tokio::join!(repository.claim_next(), repository.claim_next());
        let claimed_a = claimed_a.unwrap().expect("first worker claims a job");
        let claimed_b = claimed_b.unwrap().expect("second worker claims a job");

        assert_ne!(claimed_a.id, claimed_b.id);
        let remaining_high_priority = if highest.id == first.id {
            second.id
        } else {
            first.id
        };
        assert!([claimed_a.id, claimed_b.id].contains(&remaining_high_priority));
        assert!([claimed_a.id, claimed_b.id].contains(&low_priority.id));

        for id in [highest.id, claimed_a.id, claimed_b.id] {
            repository
                .mark_succeeded(id, serde_json::json!({"ok": true}))
                .await
                .unwrap();
        }
    }
}
