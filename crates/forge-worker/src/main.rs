use forge_storage::PgJobRepository;
use forge_worker::{HandlerRegistry, run_workers};
use std::env;
use tracing_subscriber::EnvFilter;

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

    let worker_count = env::var("WORKER_COUNT")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(4);

    tracing::info!(worker_count, "Forge Scheduler worker service starting");
    run_workers(repository, worker_count, HandlerRegistry::with_builtins()).await;
}
