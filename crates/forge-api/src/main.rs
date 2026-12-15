use axum::{Json, Router, routing::get};
use serde_json::{Value, json};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let app = Router::new().route("/health", get(health));
    let listener = tokio::net::TcpListener::bind("0.0.0.0:8080")
        .await
        .expect("bind API listener");

    tracing::info!("Forge Scheduler API listening on 0.0.0.0:8080");
    axum::serve(listener, app).await.expect("serve API");
}

async fn health() -> Json<Value> {
    Json(json!({ "status": "ok", "service": "forge-api" }))
}
