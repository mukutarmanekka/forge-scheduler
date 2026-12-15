use axum::{
    Json, Router,
    body::Body,
    extract::DefaultBodyLimit,
    extract::{ConnectInfo, Path, State},
    http::{HeaderValue, Request, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use forge_core::{Job, JobId, NewJob};
use forge_storage::{JobMetrics, PgJobRepository, WorkerInfo};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    env,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::net::TcpListener;
use tracing::{Instrument, info_span};
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

const MAX_REQUEST_BYTES: usize = 1_048_576;
const MAX_JOB_PAYLOAD_BYTES: usize = 262_144;
const MAX_JOB_TYPE_LENGTH: usize = 128;
const RATE_LIMIT_REQUESTS: u32 = 120;
const RATE_LIMIT_WINDOW: Duration = Duration::from_secs(60);

struct AppState {
    repository: PgJobRepository,
}

#[derive(Default)]
struct RateLimiter {
    clients: Mutex<HashMap<String, (Instant, u32)>>,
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
        .json()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_current_span(true)
        .with_span_list(true)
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
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .await
    .expect("serve API");
}

fn create_app(repository: PgJobRepository) -> Router {
    let state = Arc::new(AppState { repository });
    let rate_limiter = Arc::new(RateLimiter::default());

    Router::new()
        .route("/health", get(health))
        .route("/ready", get(ready))
        .route("/jobs", post(submit_job).get(list_jobs))
        .route("/jobs/{id}", get(get_job))
        .route("/jobs/{id}/cancel", post(cancel_job))
        .route("/metrics", get(prometheus_metrics))
        .route("/metrics/json", get(metrics_json))
        .route("/stats", get(metrics_json))
        .route("/workers", get(list_workers))
        .with_state(state)
        .layer(DefaultBodyLimit::max(MAX_REQUEST_BYTES))
        .layer(middleware::from_fn_with_state(rate_limiter, rate_limit))
        .layer(middleware::from_fn(request_context))
}

async fn request_context(mut request: Request<Body>, next: Next) -> Response {
    let request_id = request
        .headers()
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .filter(|value| Uuid::parse_str(value).is_ok())
        .map(str::to_owned)
        .unwrap_or_else(|| Uuid::new_v4().to_string());

    request.extensions_mut().insert(request_id.clone());
    let method = request.method().clone();
    let path = request.uri().path().to_owned();
    let span = info_span!(
        "http_request",
        request_id = %request_id,
        method = %method,
        path = %path
    );

    let mut response = next.run(request).instrument(span).await;
    tracing::info!(request_id = %request_id, method = %method, path = %path, status = response.status().as_u16(), "http request completed");
    response.headers_mut().insert(
        "x-request-id",
        HeaderValue::from_str(&request_id).expect("validated UUID is a valid header value"),
    );
    response
}

async fn rate_limit(
    State(limiter): State<Arc<RateLimiter>>,
    request: Request<Body>,
    next: Next,
) -> Response {
    let client = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ConnectInfo(address)| address.ip().to_string())
        .unwrap_or_else(|| "local-test-client".to_owned());

    let allowed = {
        let Ok(mut clients) = limiter.clients.lock() else {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        };
        let now = Instant::now();
        if clients.len() > 10_000 {
            clients.retain(|_, (window_start, _)| {
                now.duration_since(*window_start) < RATE_LIMIT_WINDOW
            });
        }
        let entry = clients.entry(client).or_insert((now, 0));
        if now.duration_since(entry.0) >= RATE_LIMIT_WINDOW {
            *entry = (now, 0);
        }
        if entry.1 >= RATE_LIMIT_REQUESTS {
            false
        } else {
            entry.1 += 1;
            true
        }
    };

    if allowed {
        next.run(request).await
    } else {
        (
            StatusCode::TOO_MANY_REQUESTS,
            Json(
                json!({ "error": "rate limit exceeded; retry after the current 60-second window" }),
            ),
        )
            .into_response()
    }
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

    if job.job_type.len() > MAX_JOB_TYPE_LENGTH {
        return Err(ApiError {
            status: StatusCode::BAD_REQUEST,
            message: format!("job_type must not exceed {MAX_JOB_TYPE_LENGTH} bytes"),
        });
    }

    let payload_size = serde_json::to_vec(&job.payload)
        .map_err(internal_error)?
        .len();
    if payload_size > MAX_JOB_PAYLOAD_BYTES {
        return Err(ApiError {
            status: StatusCode::PAYLOAD_TOO_LARGE,
            message: format!("job payload must not exceed {MAX_JOB_PAYLOAD_BYTES} bytes"),
        });
    }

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

async fn metrics_json(State(state): State<Arc<AppState>>) -> Result<Json<JobMetrics>, ApiError> {
    state
        .repository
        .metrics()
        .await
        .map(Json)
        .map_err(internal_error)
}

async fn list_workers(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Vec<WorkerInfo>>, ApiError> {
    state
        .repository
        .list_workers()
        .await
        .map(Json)
        .map_err(internal_error)
}

async fn prometheus_metrics(State(state): State<Arc<AppState>>) -> Result<Response, ApiError> {
    let jobs = state.repository.metrics().await.map_err(internal_error)?;
    let workers = state
        .repository
        .list_workers()
        .await
        .map_err(internal_error)?;
    let live_workers = workers.iter().filter(|worker| worker.is_alive).count();
    let stale_workers = workers.len() - live_workers;

    let body = format!(
        "# HELP forge_jobs Current jobs by lifecycle state.\n# TYPE forge_jobs gauge\nforge_jobs{{state=\"pending\"}} {}\nforge_jobs{{state=\"running\"}} {}\nforge_jobs{{state=\"succeeded\"}} {}\nforge_jobs{{state=\"failed\"}} {}\nforge_jobs{{state=\"cancelled\"}} {}\n# HELP forge_oldest_pending_seconds Age of the oldest eligible pending job.\n# TYPE forge_oldest_pending_seconds gauge\nforge_oldest_pending_seconds {}\n# HELP forge_average_execution_seconds Average completed job execution time.\n# TYPE forge_average_execution_seconds gauge\nforge_average_execution_seconds {}\n# HELP forge_workers Number of registered workers by liveness.\n# TYPE forge_workers gauge\nforge_workers{{state=\"alive\"}} {}\nforge_workers{{state=\"stale\"}} {}\n",
        jobs.pending,
        jobs.running,
        jobs.succeeded,
        jobs.failed,
        jobs.cancelled,
        jobs.oldest_pending_seconds.unwrap_or(0.0),
        jobs.average_execution_seconds.unwrap_or(0.0),
        live_workers,
        stale_workers,
    );
    Ok((
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
        .into_response())
}

fn internal_error(error: impl std::fmt::Display) -> ApiError {
    tracing::error!(%error, "API operation failed");
    ApiError {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        message: "internal server error".to_owned(),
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
        assert!(response.headers().contains_key("x-request-id"));
    }

    #[tokio::test]
    async fn preserves_a_valid_caller_request_id() {
        let request_id = Uuid::new_v4().to_string().to_uppercase();
        let response = test_app()
            .oneshot(
                Request::get("/health")
                    .header("x-request-id", request_id.clone())
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            response
                .headers()
                .get("x-request-id")
                .unwrap()
                .to_str()
                .unwrap(),
            request_id
        );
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

    #[tokio::test]
    async fn rejects_job_payloads_over_the_payload_limit_before_database_access() {
        let body = json!({
            "job_type": "echo",
            "payload": "x".repeat(MAX_JOB_PAYLOAD_BYTES + 1),
            "priority": 0,
            "max_attempts": 1
        });
        let response = test_app()
            .oneshot(
                Request::post("/jobs")
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[tokio::test]
    async fn rejects_oversized_request_bodies_before_handler_execution() {
        let response = test_app()
            .oneshot(
                Request::post("/jobs")
                    .header("content-type", "application/json")
                    .body(Body::from(vec![b'x'; MAX_REQUEST_BYTES + 1]))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[tokio::test]
    async fn rate_limiter_rejects_requests_after_the_configured_window_budget() {
        let app = test_app();
        for _ in 0..RATE_LIMIT_REQUESTS {
            let response = app
                .clone()
                .oneshot(Request::get("/health").body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
        }
        let response = app
            .oneshot(Request::get("/health").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    }
}
