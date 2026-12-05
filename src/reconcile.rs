//! Full-resync reconciliation loop: list Ingress (+ HTTPRoute) → desired → Admin API.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use k8s_openapi::api::networking::v1::Ingress;
use kube::api::ListParams;
use kube::{Api, Client, ResourceExt};
use tracing::{info, warn};

use crate::admin::AdminClient;
use crate::config::Config;
use crate::translate::{
    httproute_to_desired, ingress_to_desired, is_managed_id, DesiredState, HttpRouteView,
};

pub async fn run_loop(cfg: Arc<Config>, admin: AdminClient, client: Client) -> Result<()> {
    loop {
        if let Err(e) = reconcile_once(&cfg, &admin, &client).await {
            warn!(error = %e, "reconcile failed");
        }
        tokio::time::sleep(Duration::from_secs(cfg.resync_secs.max(5))).await;
    }
}

async fn reconcile_once(cfg: &Config, admin: &AdminClient, client: &Client) -> Result<()> {
    admin.health().await.context("admin health")?;

    let mut desired = DesiredState::default();

    let ingresses: Api<Ingress> = if cfg.watch_namespace.is_empty() {
        Api::all(client.clone())
    } else {
        Api::namespaced(client.clone(), &cfg.watch_namespace)
    };

    let list = ingresses.list(&ListParams::default()).await?;
    for ing in list {
        let name = ing.name_any();
        let partial = ingress_to_desired(&ing, &cfg.ingress_class);
        if !partial.routes.is_empty() {
            info!(
                ingress = %name,
                routes = partial.routes.len(),
                "translated ingress"
            );
        }
        desired.upstreams.extend(partial.upstreams);
        desired.routes.extend(partial.routes);
    }

    if cfg.enable_gateway_api {
        if let Err(e) = collect_httproutes(cfg, client, &mut desired).await {
            warn!(error = %e, "HTTPRoute sync skipped (CRD missing?)");
        }
    }

    apply_desired(admin, &desired).await
}

async fn collect_httproutes(
    cfg: &Config,
    client: &Client,
    desired: &mut DesiredState,
) -> Result<()> {
    // Dynamic API for gateway.networking.k8s.io/v1 HTTPRoute
    use kube::api::{DynamicObject, GroupVersionKind};
    use kube::discovery::ApiResource;

    let gvk = GroupVersionKind::gvk("gateway.networking.k8s.io", "v1", "HTTPRoute");
    let ar = ApiResource::from_gvk(&gvk);
    let api: Api<DynamicObject> = if cfg.watch_namespace.is_empty() {
        Api::all_with(client.clone(), &ar)
    } else {
        Api::namespaced_with(client.clone(), &cfg.watch_namespace, &ar)
    };

    let list = api.list(&ListParams::default()).await?;
    for obj in list {
        let json = serde_json::to_value(&obj)?;
        match serde_json::from_value::<HttpRouteView>(json) {
            Ok(view) => {
                let partial = httproute_to_desired(&view);
                info!(
                    httproute = %view.metadata.name,
                    routes = partial.routes.len(),
                    "translated httproute"
                );
                desired.upstreams.extend(partial.upstreams);
                desired.routes.extend(partial.routes);
            }
            Err(e) => warn!(error = %e, "skip malformed HTTPRoute"),
        }
    }
    Ok(())
}

async fn apply_desired(admin: &AdminClient, desired: &DesiredState) -> Result<()> {
    let desired_route_ids: HashSet<String> =
        desired.routes.iter().map(|r| r.id.clone()).collect();
    let desired_up_ids: HashSet<String> = desired.upstreams.iter().map(|u| u.id.clone()).collect();

    // Upsert upstreams first (routes reference them).
    for up in &desired.upstreams {
        admin.upsert_upstream(up).await?;
    }
    for route in &desired.routes {
        admin.upsert_route(route).await?;
    }

    // Delete managed orphans.
    let existing_routes = admin.list_routes().await?;
    for r in existing_routes {
        if is_managed_id(&r.id) && !desired_route_ids.contains(&r.id) {
            admin.delete_route(&r.id).await?;
        }
    }
    let existing_ups = admin.list_upstreams().await?;
    for u in existing_ups {
        if is_managed_id(&u.id) && !desired_up_ids.contains(&u.id) {
            let _ = admin.delete_upstream(&u.id).await;
        }
    }

    info!(
        routes = desired.routes.len(),
        upstreams = desired.upstreams.len(),
        "reconcile complete"
    );
    Ok(())
}
