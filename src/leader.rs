//! Minimal Lease-based leader election. Only the leader runs reconcile.

use std::time::Duration;

use anyhow::{Context, Result};
use k8s_openapi::api::coordination::v1::Lease;
use kube::api::{Api, Patch, PatchParams, PostParams};
use kube::Client;
use tracing::{info, warn};

const LEASE_DURATION_SECS: i32 = 15;

#[derive(Clone)]
pub struct LeaderElector {
    api: Api<Lease>,
    name: String,
    identity: String,
}

impl LeaderElector {
    pub fn new(client: Client, namespace: &str, name: impl Into<String>) -> Self {
        let identity = std::env::var("POD_NAME").unwrap_or_else(|_| {
            format!(
                "pulsegw-ingress-{}",
                std::process::id()
            )
        });
        Self {
            api: Api::namespaced(client, namespace),
            name: name.into(),
            identity,
        }
    }

    /// Try to acquire or renew the lease. Returns true if this instance is leader.
    pub async fn try_lead(&self) -> Result<bool> {
        let now = chrono::Utc::now();
        match self.api.get(&self.name).await {
            Ok(existing) => {
                let holder = existing
                    .spec
                    .as_ref()
                    .and_then(|s| s.holder_identity.clone())
                    .unwrap_or_default();
                let renew = existing
                    .spec
                    .as_ref()
                    .and_then(|s| s.renew_time.as_ref())
                    .map(|t| t.0.timestamp())
                    .unwrap_or(0);
                let expired = now.timestamp() - renew > i64::from(LEASE_DURATION_SECS);
                if holder == self.identity || expired || holder.is_empty() {
                    self.patch_lease(now).await?;
                    if holder != self.identity {
                        info!(identity = %self.identity, "acquired leadership");
                    }
                    Ok(true)
                } else {
                    Ok(false)
                }
            }
            Err(kube::Error::Api(e)) if e.code == 404 => {
                self.create_lease(now).await?;
                info!(identity = %self.identity, "created lease; acquired leadership");
                Ok(true)
            }
            Err(e) => Err(e).context("get lease"),
        }
    }

    async fn create_lease(&self, now: chrono::DateTime<chrono::Utc>) -> Result<()> {
        let body = serde_json::json!({
            "apiVersion": "coordination.k8s.io/v1",
            "kind": "Lease",
            "metadata": { "name": self.name },
            "spec": {
                "holderIdentity": self.identity,
                "leaseDurationSeconds": LEASE_DURATION_SECS,
                "acquireTime": now,
                "renewTime": now
            }
        });
        let lease: Lease = serde_json::from_value(body).context("lease json")?;
        self.api
            .create(&PostParams::default(), &lease)
            .await
            .context("create lease")?;
        Ok(())
    }

    async fn patch_lease(&self, now: chrono::DateTime<chrono::Utc>) -> Result<()> {
        let patch = serde_json::json!({
            "spec": {
                "holderIdentity": self.identity,
                "leaseDurationSeconds": LEASE_DURATION_SECS,
                "renewTime": now
            }
        });
        match self
            .api
            .patch(
                &self.name,
                &PatchParams::default(),
                &Patch::Merge(&patch),
            )
            .await
        {
            Ok(_) => Ok(()),
            Err(e) => {
                warn!(error = %e, "lease patch failed");
                Err(e).context("patch lease")
            }
        }
    }
}

pub async fn election_loop(elector: LeaderElector) -> bool {
    match elector.try_lead().await {
        Ok(v) => v,
        Err(e) => {
            warn!(error = %e, "leader election error");
            false
        }
    }
}

pub fn renew_interval() -> Duration {
    Duration::from_secs(5)
}
