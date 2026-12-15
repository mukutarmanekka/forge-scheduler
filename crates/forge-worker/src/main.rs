use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    tracing::info!("Forge Scheduler worker crate provides the in-process worker pool");
    tracing::info!("Workers are started by forge-api for the in-memory queue milestone");
}
