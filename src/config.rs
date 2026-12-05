use clap::Parser;

#[derive(Debug, Clone, Parser)]
#[command(name = "pulsegw-ingress", about = "Sync Kubernetes Ingress/HTTPRoute → PulseGW")]
pub struct Config {
    /// PulseGW Admin API base URL (e.g. http://pulsegw.default.svc:9180).
    #[arg(long, env = "PULSEGW_ADMIN_URL", default_value = "http://127.0.0.1:9180")]
    pub admin_url: String,

    /// Bearer token for PulseGW Admin API.
    #[arg(long, env = "PULSEGW_ADMIN_TOKEN", default_value = "pulsegw-dev-token")]
    pub admin_token: String,

    /// IngressClass name this controller claims.
    #[arg(long, env = "INGRESS_CLASS", default_value = "pulsegw")]
    pub ingress_class: String,

    /// Watch only this namespace (empty = all namespaces).
    #[arg(long, env = "WATCH_NAMESPACE", default_value = "")]
    pub watch_namespace: String,

    /// Enable Gateway API HTTPRoute reconciliation.
    #[arg(long, env = "ENABLE_GATEWAY_API", default_value_t = true)]
    pub enable_gateway_api: bool,

    /// Resync period in seconds.
    #[arg(long, env = "RESYNC_SECS", default_value_t = 30)]
    pub resync_secs: u64,

    /// Enable Lease-based leader election (recommended for replicaCount > 1).
    #[arg(long, env = "LEADER_ELECTION", default_value_t = true)]
    pub leader_election: bool,

    /// Namespace for the leader Lease object.
    #[arg(long, env = "LEASE_NAMESPACE", default_value = "")]
    pub lease_namespace: String,

    /// Name of the leader Lease object.
    #[arg(long, env = "LEASE_NAME", default_value = "pulsegw-ingress-leader")]
    pub lease_name: String,
}
