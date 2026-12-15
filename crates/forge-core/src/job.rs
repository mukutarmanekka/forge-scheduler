use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

pub type JobId = Uuid;

/// A job's durable lifecycle state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    Pending,
    Running,
    Succeeded,
    Failed,
    Cancelled,
}

/// Input required to enqueue a job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NewJob {
    pub job_type: String,
    pub payload: serde_json::Value,
    pub priority: i16,
    pub max_attempts: u32,
    /// Optional UTC time when the job becomes eligible for execution.
    pub run_at: Option<DateTime<Utc>>,
}

/// Persisted job representation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Job {
    pub id: JobId,
    pub job_type: String,
    pub payload: serde_json::Value,
    pub priority: i16,
    pub state: JobState,
    pub attempts: u32,
    pub max_attempts: u32,
    pub result: Option<serde_json::Value>,
    pub last_error: Option<String>,
    pub scheduled_at: Option<DateTime<Utc>>,
    pub cancel_requested: bool,
}

impl Job {
    pub fn from_new(input: NewJob) -> Result<Self, JobError> {
        if input.job_type.trim().is_empty() {
            return Err(JobError::EmptyJobType);
        }
        if input.max_attempts == 0 {
            return Err(JobError::ZeroMaxAttempts);
        }
        if input.max_attempts > i32::MAX as u32 {
            return Err(JobError::MaxAttemptsTooLarge);
        }

        Ok(Self {
            id: Uuid::new_v4(),
            job_type: input.job_type,
            payload: input.payload,
            priority: input.priority,
            state: JobState::Pending,
            attempts: 0,
            max_attempts: input.max_attempts,
            result: None,
            last_error: None,
            scheduled_at: input.run_at,
            cancel_requested: false,
        })
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum JobError {
    #[error("job type must not be empty")]
    EmptyJobType,
    #[error("max_attempts must be greater than zero")]
    ZeroMaxAttempts,
    #[error("max_attempts must not exceed the PostgreSQL INTEGER limit")]
    MaxAttemptsTooLarge,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> NewJob {
        NewJob {
            job_type: "echo".to_owned(),
            payload: serde_json::json!({"message": "hello"}),
            priority: 5,
            max_attempts: 3,
            run_at: None,
        }
    }

    #[test]
    fn creates_pending_job_with_zero_attempts() {
        let job = Job::from_new(sample()).expect("valid job");
        assert_eq!(job.state, JobState::Pending);
        assert_eq!(job.attempts, 0);
        assert_eq!(job.max_attempts, 3);
        assert!(job.result.is_none());
    }

    #[test]
    fn rejects_blank_job_type() {
        let mut input = sample();
        input.job_type = "  ".to_owned();
        assert_eq!(Job::from_new(input), Err(JobError::EmptyJobType));
    }

    #[test]
    fn rejects_zero_max_attempts() {
        let mut input = sample();
        input.max_attempts = 0;
        assert_eq!(Job::from_new(input), Err(JobError::ZeroMaxAttempts));
    }

    #[test]
    fn rejects_max_attempts_above_postgres_integer_limit() {
        let mut input = sample();
        input.max_attempts = i32::MAX as u32 + 1;
        assert_eq!(Job::from_new(input), Err(JobError::MaxAttemptsTooLarge));
    }
}
