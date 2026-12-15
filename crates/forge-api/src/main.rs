use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use forge_core::{Job, JobId, NewJob};
use forge_worker::{HandlerRegistry, JobQueue, JobStore, WorkerPool};
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

struct AppState {
    store: JobStore,
    queue: JobQueue,
    _workers: WorkerPool,
}

#[derive(Debug)]
struct ApiError {
    status: StatusCode,
    message: String,
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.status, Json(json!({ "error": self.message }))).into_response()
    }
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let app = create_app(4, 128);
    let listener = TcpListener::bind("0.0.0.0:8080")
        .await
        .expect("bind API listener");

    tracing::info!("Forge Scheduler API listening on 0.0.0.0:8080");
    axum::serve(listener, app).await.expect("serve API");
}

fn create_app(worker_count: usize, queue_capacity: usize) -> Router {
    let store = JobStore::default();
    let queue = JobQueue::new(queue_capacity);
    let workers = WorkerPool::start(
        worker_count,
        store.clone(),
        queue.clone(),
        HandlerRegistry::with_builtins(),
    );

    let state = Arc::new(AppState {
        store,
        queue,
        _workers: workers,
    });
    Router::new()
        .route("/health", get(health))
        .route("/jobs", post(submit_job).get(list_jobs))
        .route("/jobs/{id}", get(get_job))
        .with_state(state)
}

async fn health() -> Json<Value> {
    Json(json!({ "status": "ok", "service": "forge-api" }))
}

async fn submit_job(
    State(state): State<Arc<AppState>>,
    Json(input): Json<NewJob>,
) -> Result<(StatusCode, Json<Job>), ApiError> {
    let job = Job::from_new(input).map_err(|error| ApiError {
        status: StatusCode::BAD_REQUEST,
        message: error.to_string(),
    })?;

    state.store.insert(job.clone()).await;
    if state.queue.enqueue(job.id).await.is_err() {
        state.store.remove(job.id).await;
        return Err(ApiError {
            status: StatusCode::SERVICE_UNAVAILABLE,
            message: "job queue is unavailable".to_owned(),
        });
    }

    Ok((StatusCode::ACCEPTED, Json(job)))
}

async fn get_job(
    State(state): State<Arc<AppState>>,
    Path(id): Path<JobId>,
) -> Result<Json<Job>, ApiError> {
    state.store.get(id).await.map(Json).ok_or_else(|| ApiError {
        status: StatusCode::NOT_FOUND,
        message: format!("job '{id}' was not found"),
    })
}

async fn list_jobs(State(state): State<Arc<AppState>>) -> Json<Vec<Job>> {
    Json(state.store.list().await)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    #[tokio::test]
    async fn health_endpoint_returns_ok() {
        let response = create_app(1, 8)
            .oneshot(Request::get("/health").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn rejects_invalid_job_submission() {
        let response = create_app(1, 8)
            .oneshot(
                Request::post("/jobs")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"job_type":"","payload":{},"priority":0,"max_attempts":1}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn accepts_job_submission() {
        let response = create_app(1, 8)
            .oneshot(
                Request::post("/jobs")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"job_type":"echo","payload":{"hello":"world"},"priority":1,"max_attempts":2}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::ACCEPTED);
    }
}
