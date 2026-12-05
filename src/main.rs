mod admin;
mod config;
mod leader;
mod reconcile;
mod translate;

use std::sync::Arc;

use anyhow::Context;
use clap::Parser;
use tracing::info;
use tracing_subscriber::EnvFilter;

use crate::admin::AdminClient;
use crate::config::Config;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .compact()
        .init();

    let cfg = Arc::new(Config::parse());
    info!(
        admin = %cfg.admin_url,
        class = %cfg.ingress_class,
        gateway_api = cfg.enable_gateway_api,
        "starting pulsegw-ingress"
    );

    let admin = AdminClient::new(cfg.admin_url.clone(), cfg.admin_token.clone())?;
    admin.health().await.context("initial admin health check")?;

    let client = kube::Client::try_default()
        .await
        .context("kubernetes client")?;

    reconcile::run_loop(cfg, admin, client).await
}
