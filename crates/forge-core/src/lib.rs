//! Domain primitives shared by the Forge Scheduler services.

pub mod job;

pub use job::{Job, JobError, JobId, JobState, NewJob};
