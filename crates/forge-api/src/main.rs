use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use forge_core::{Job, JobId, NewJob};
use forge_storage::PgJobRepository;
use serde_json::{Value, json};
use std::{env, sync::Arc};
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

struct AppState {
    repository: PgJobRepository,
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

    let database_url = env::var("DATABASE_URL").expect("DATABASE_URL must be set");
    let repository = PgJobRepository::connect(&database_url)
        .await
        .expect("connect to PostgreSQL");
    repository.migrate().await.expect("run database migrations");
    repository.ping().await.expect("check database connection");

    let app = create_app(repository);
    let listener = TcpListener::bind("0.0.0.0:8080")
        .await
        .expect("bind API listener");

    tracing::info!("Forge Scheduler API listening on 0.0.0.0:8080");
    axum::serve(listener, app).await.expect("serve API");
}

fn create_app(repository: PgJobRepository) -> Router {
    let state = Arc::new(AppState { repository });
    Router::new()
        .route("/health", get(health))
        .route("/ready", get(ready))
        .route("/jobs", post(submit_job).get(list_jobs))
        .route("/jobs/{id}", get(get_job))
        .route("/jobs/{id}/cancel", post(cancel_job))
        .route("/metrics", get(metrics))
        .with_state(state)
}

async fn health() -> Json<Value> {
    Json(json!({ "status": "ok", "service": "forge-api" }))
}

async fn ready(State(state): State<Arc<AppState>>) -> Result<Json<Value>, ApiError> {
    state.repository.ping().await.map_err(internal_error)?;
    Ok(Json(json!({ "status": "ready", "database": "connected" })))
}

async fn submit_job(
    State(state): State<Arc<AppState>>,
    Json(input): Json<NewJob>,
) -> Result<(StatusCode, Json<Job>), ApiError> {
    let job = Job::from_new(input).map_err(|error| ApiError {
        status: StatusCode::BAD_REQUEST,
        message: error.to_string(),
    })?;

    state
        .repository
        .insert(&job)
        .await
        .map_err(internal_error)?;
    Ok((StatusCode::ACCEPTED, Json(job)))
}

async fn get_job(
    State(state): State<Arc<AppState>>,
    Path(id): Path<JobId>,
) -> Result<Json<Job>, ApiError> {
    state
        .repository
        .get(id)
        .await
        .map_err(internal_error)?
        .map(Json)
        .ok_or_else(|| ApiError {
            status: StatusCode::NOT_FOUND,
            message: format!("job '{id}' was not found"),
        })
}

async fn list_jobs(State(state): State<Arc<AppState>>) -> Result<Json<Vec<Job>>, ApiError> {
    state
        .repository
        .list()
        .await
        .map(Json)
        .map_err(internal_error)
}

async fn cancel_job(
    State(state): State<Arc<AppState>>,
    Path(id): Path<JobId>,
) -> Result<Json<Job>, ApiError> {
    state
        .repository
        .cancel(id)
        .await
        .map_err(internal_error)?
        .map(Json)
        .ok_or_else(|| ApiError {
            status: StatusCode::NOT_FOUND,
            message: format!("job '{id}' was not found"),
        })
}

async fn metrics(
    State(state): State<Arc<AppState>>,
) -> Result<Json<forge_storage::JobMetrics>, ApiError> {
    state
        .repository
        .metrics()
        .await
        .map(Json)
        .map_err(internal_error)
}

fn internal_error(error: impl std::fmt::Display) -> ApiError {
    tracing::error!(%error, "API database operation failed");
    ApiError {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        message: "database operation failed".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    fn test_app() -> Router {
        let repository = PgJobRepository::connect_lazy(
            "postgres://forge:forge_dev_password@localhost:5434/forge_scheduler",
        )
        .expect("lazy pool configuration");
        create_app(repository)
    }

    #[tokio::test]
    async fn health_endpoint_reports_liveness_without_database_access() {
        let response = test_app()
            .oneshot(Request::get("/health").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn rejects_invalid_job_submission_before_database_access() {
        let response = test_app()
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
}
