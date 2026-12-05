//! Event-driven + resync reconciliation: watch Ingress → desired → Admin API.
//! Optional Lease leader election; non-leaders idle.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use futures::StreamExt;
use k8s_openapi::api::networking::v1::Ingress;
use kube::api::{ListParams, Patch, PatchParams};
use kube::runtime::watcher::{self, Event};
use kube::{Api, Client, ResourceExt};
use tracing::{info, warn};

use crate::admin::AdminClient;
use crate::config::Config;
use crate::leader::{election_loop, renew_interval, LeaderElector};
use crate::translate::{
    httproute_to_desired, ingress_to_desired, is_managed_id, DesiredState, HttpRouteView,
};

pub async fn run_loop(cfg: Arc<Config>, admin: AdminClient, client: Client) -> Result<()> {
    let is_leader = Arc::new(AtomicBool::new(!cfg.leader_election));
    if cfg.leader_election {
        let ns = if cfg.lease_namespace.is_empty() {
            std::env::var("POD_NAMESPACE").unwrap_or_else(|_| "default".into())
        } else {
            cfg.lease_namespace.clone()
        };
        let elector = LeaderElector::new(client.clone(), &ns, cfg.lease_name.clone());
        let flag = Arc::clone(&is_leader);
        tokio::spawn(async move {
            loop {
                let lead = election_loop(elector.clone()).await;
                flag.store(lead, Ordering::Release);
                tokio::time::sleep(renew_interval()).await;
            }
        });
    }

    let ingresses: Api<Ingress> = if cfg.watch_namespace.is_empty() {
        Api::all(client.clone())
    } else {
        Api::namespaced(client.clone(), &cfg.watch_namespace)
    };

    let watch_cfg = Arc::clone(&cfg);
    let watch_admin = admin.clone();
    let watch_client = client.clone();
    let watch_leader = Arc::clone(&is_leader);
    let watch_api = ingresses.clone();

    tokio::spawn(async move {
        let mut stream = watcher::watcher(watch_api, watcher::Config::default()).boxed();
        while let Some(ev) = stream.next().await {
            match ev {
                Ok(Event::Apply(ing) | Event::InitApply(ing)) => {
                    if !watch_leader.load(Ordering::Acquire) {
                        continue;
                    }
                    let name = ing.name_any();
                    info!(ingress = %name, "watch apply; reconciling");
                    if let Err(e) =
                        reconcile_once(&watch_cfg, &watch_admin, &watch_client).await
                    {
                        warn!(error = %e, "watch reconcile failed");
                    }
                }
                Ok(Event::Delete(ing)) => {
                    if !watch_leader.load(Ordering::Acquire) {
                        continue;
                    }
                    info!(ingress = %ing.name_any(), "watch delete; reconciling");
                    if let Err(e) =
                        reconcile_once(&watch_cfg, &watch_admin, &watch_client).await
                    {
                        warn!(error = %e, "watch reconcile failed");
                    }
                }
                Ok(Event::Init | Event::InitDone) => {}
                Err(e) => warn!(error = %e, "ingress watch error"),
            }
        }
    });

    loop {
        if is_leader.load(Ordering::Acquire) {
            if let Err(e) = reconcile_once(&cfg, &admin, &client).await {
                warn!(error = %e, "reconcile failed");
            }
        } else {
            info!("standby (not leader); skipping reconcile");
        }
        tokio::time::sleep(Duration::from_secs(cfg.resync_secs.max(5))).await;
    }
}

async fn reconcile_once(cfg: &Config, admin: &AdminClient, client: &Client) -> Result<()> {
    admin.health().await.context("admin health")?;

    let mut desired = DesiredState::default();
    let mut touched_ingresses: Vec<(String, String)> = Vec::new();

    let ingresses: Api<Ingress> = if cfg.watch_namespace.is_empty() {
        Api::all(client.clone())
    } else {
        Api::namespaced(client.clone(), &cfg.watch_namespace)
    };

    let list = ingresses.list(&ListParams::default()).await?;
    for ing in list {
        let name = ing.name_any();
        let ns = ing.namespace().unwrap_or_else(|| "default".into());
        let partial = ingress_to_desired(&ing, &cfg.ingress_class);
        if !partial.routes.is_empty() {
            info!(
                ingress = %name,
                routes = partial.routes.len(),
                "translated ingress"
            );
            touched_ingresses.push((ns, name));
        }
        desired.upstreams.extend(partial.upstreams);
        desired.routes.extend(partial.routes);
    }

    if cfg.enable_gateway_api {
        if let Err(e) = collect_httproutes(cfg, client, &mut desired).await {
            warn!(error = %e, "HTTPRoute sync skipped (CRD missing?)");
        }
    }

    apply_desired(admin, &desired).await?;

    for (ns, name) in touched_ingresses {
        if let Err(e) = patch_ingress_synced(client, &ns, &name).await {
            warn!(ingress = %name, error = %e, "status annotation patch failed");
        }
    }
    Ok(())
}

async fn patch_ingress_synced(client: &Client, ns: &str, name: &str) -> Result<()> {
    let api: Api<Ingress> = Api::namespaced(client.clone(), ns);
    let now = chrono::Utc::now().to_rfc3339();
    let patch = serde_json::json!({
        "metadata": {
            "annotations": {
                "pulsegw.io/synced-at": now,
                "pulsegw.io/status": "Synced"
            }
        }
    });
    api.patch(name, &PatchParams::default(), &Patch::Merge(&patch))
        .await
        .context("patch ingress annotations")?;
    Ok(())
}

async fn collect_httproutes(
    cfg: &Config,
    client: &Client,
    desired: &mut DesiredState,
) -> Result<()> {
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

    for up in &desired.upstreams {
        admin.upsert_upstream(up).await?;
    }
    for route in &desired.routes {
        admin.upsert_route(route).await?;
    }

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
