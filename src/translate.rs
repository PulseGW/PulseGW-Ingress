//! Translate Kubernetes Ingress / HTTPRoute objects into PulseGW desired state.

use k8s_openapi::api::networking::v1::Ingress;
use tracing::warn;

use crate::admin::{Route, Upstream, UpstreamNode};

pub const MANAGED_PREFIX: &str = "k8s.";

#[derive(Clone, Debug, Default)]
pub struct DesiredState {
    pub upstreams: Vec<Upstream>,
    pub routes: Vec<Route>,
}

pub fn is_managed_id(id: &str) -> bool {
    id.starts_with(MANAGED_PREFIX)
}

pub fn ingress_to_desired(ing: &Ingress, ingress_class: &str) -> DesiredState {
    let mut out = DesiredState::default();
    let meta = match &ing.metadata {
        m if m.name.is_some() => m,
        _ => return out,
    };
    let name = meta.name.clone().unwrap_or_default();
    let ns = meta.namespace.clone().unwrap_or_else(|| "default".into());

    let class_ok = ing
        .spec
        .as_ref()
        .and_then(|s| s.ingress_class_name.as_deref())
        .map(|c| c == ingress_class)
        .unwrap_or(false);
    if !class_ok {
        return out;
    }

    let Some(spec) = &ing.spec else {
        return out;
    };
    let Some(rules) = &spec.rules else {
        return out;
    };

    for (ri, rule) in rules.iter().enumerate() {
        let host = rule.host.clone().unwrap_or_default();
        let Some(http) = &rule.http else {
            continue;
        };
        for (pi, path) in http.paths.iter().enumerate() {
            let backend = match &path.backend.service {
                Some(svc) => svc,
                None => {
                    warn!(ingress = %name, "path without service backend skipped");
                    continue;
                }
            };
            let svc_name = backend.name.clone();
            let port = backend
                .port
                .as_ref()
                .and_then(|p| p.number)
                .unwrap_or(80) as u16;

            let up_id = format!("{MANAGED_PREFIX}{ns}.{name}.up.{ri}.{pi}");
            let route_id = format!("{MANAGED_PREFIX}{ns}.{name}.rt.{ri}.{pi}");

            let uri = normalize_ingress_path(
                path.path.as_deref().unwrap_or("/"),
                path.path_type.as_str(),
            );

            let https_anno = meta
                .annotations
                .as_ref()
                .and_then(|a| {
                    a.get("pulsegw.io/backend-protocol")
                        .or_else(|| a.get("nginx.ingress.kubernetes.io/backend-protocol"))
                })
                .map(|v| v.eq_ignore_ascii_case("https"))
                .unwrap_or(false);
            let scheme = if https_anno || port == 443 {
                "https"
            } else {
                "http"
            };

            out.upstreams.push(Upstream {
                id: up_id.clone(),
                nodes: vec![UpstreamNode {
                    host: format!("{svc_name}.{ns}.svc.cluster.local"),
                    port,
                    weight: 1,
                }],
                scheme: scheme.into(),
                lb: "round_robin".into(),
                health_check: None,
                circuit_breaker: None,
                hash_on: None,
                sticky_cookie: None,
            });

            let plugins = vec![serde_json::json!({
                "name": "logging",
                "enabled": true,
                "config": {}
            })];
            let hosts = if host.is_empty() {
                vec![]
            } else {
                vec![host.clone()]
            };

            out.routes.push(Route {
                id: route_id,
                uri,
                methods: vec![],
                hosts,
                upstream_id: up_id,
                plugins,
                priority: 100 - pi as i32,
                timeout: None,
            });
        }
    }

    out
}

fn normalize_ingress_path(path: &str, path_type: &str) -> String {
    let p = if path.is_empty() { "/" } else { path };
    match path_type {
        "Exact" => p.to_string(),
        "ImplementationSpecific" | "Prefix" | "PathPrefix" | _ => {
            if p.ends_with("/*") {
                p.to_string()
            } else if p.ends_with('/') {
                format!("{p}*")
            } else {
                format!("{p}/*")
            }
        }
    }
}

/// Minimal HTTPRoute (Gateway API) JSON shape — avoids hard dependency on CRD types.
#[derive(Debug, serde::Deserialize)]
pub struct HttpRouteView {
    pub metadata: Meta,
    pub spec: HttpRouteSpec,
}

#[derive(Debug, serde::Deserialize)]
pub struct Meta {
    pub name: String,
    pub namespace: Option<String>,
}

#[derive(Debug, serde::Deserialize)]
pub struct HttpRouteSpec {
    #[serde(default)]
    pub hostnames: Vec<String>,
    #[serde(default)]
    pub rules: Vec<HttpRouteRule>,
}

#[derive(Debug, serde::Deserialize)]
pub struct HttpRouteRule {
    #[serde(default)]
    pub matches: Vec<HttpRouteMatch>,
    #[serde(default, rename = "backendRefs")]
    pub backend_refs: Vec<BackendRef>,
}

#[derive(Debug, serde::Deserialize)]
pub struct HttpRouteMatch {
    pub path: Option<PathMatch>,
}

#[derive(Debug, serde::Deserialize)]
pub struct PathMatch {
    #[serde(rename = "type")]
    pub type_: Option<String>,
    pub value: Option<String>,
}

#[derive(Debug, serde::Deserialize)]
pub struct BackendRef {
    pub name: String,
    pub port: Option<u16>,
    pub namespace: Option<String>,
}

pub fn httproute_to_desired(route: &HttpRouteView) -> DesiredState {
    let mut out = DesiredState::default();
    let ns = route
        .metadata
        .namespace
        .clone()
        .unwrap_or_else(|| "default".into());
    let name = &route.metadata.name;

    for (ri, rule) in route.spec.rules.iter().enumerate() {
        let path = rule
            .matches
            .first()
            .and_then(|m| m.path.as_ref())
            .map(|p| {
                normalize_ingress_path(
                    p.value.as_deref().unwrap_or("/"),
                    p.type_.as_deref().unwrap_or("PathPrefix"),
                )
            })
            .unwrap_or_else(|| "/*".into());

        let Some(backend) = rule.backend_refs.first() else {
            continue;
        };
        let bns = backend.namespace.clone().unwrap_or_else(|| ns.clone());
        let port = backend.port.unwrap_or(80);
        let up_id = format!("{MANAGED_PREFIX}{ns}.{name}.gw.up.{ri}");
        let route_id = format!("{MANAGED_PREFIX}{ns}.{name}.gw.rt.{ri}");
        let scheme = if port == 443 { "https" } else { "http" };

        out.upstreams.push(Upstream {
            id: up_id.clone(),
            nodes: vec![UpstreamNode {
                host: format!("{}.{}.svc.cluster.local", backend.name, bns),
                port,
                weight: 1,
            }],
            scheme: scheme.into(),
            lb: "round_robin".into(),
            health_check: None,
            circuit_breaker: None,
            hash_on: None,
            sticky_cookie: None,
        });
        out.routes.push(Route {
            id: route_id,
            uri: path,
            methods: vec![],
            hosts: route.spec.hostnames.clone(),
            upstream_id: up_id,
            plugins: vec![serde_json::json!({
                "name": "logging",
                "enabled": true,
                "config": {}
            })],
            priority: 50,
            timeout: None,
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_path() {
        assert_eq!(normalize_ingress_path("/api", "Prefix"), "/api/*");
        assert_eq!(normalize_ingress_path("/api/", "Prefix"), "/api/*");
        assert_eq!(normalize_ingress_path("/x", "Exact"), "/x");
    }

    #[test]
    fn httproute_copies_hostnames_and_https_port() {
        let view = HttpRouteView {
            metadata: Meta {
                name: "demo".into(),
                namespace: Some("ns".into()),
            },
            spec: HttpRouteSpec {
                hostnames: vec!["api.example.com".into()],
                rules: vec![HttpRouteRule {
                    matches: vec![HttpRouteMatch {
                        path: Some(PathMatch {
                            type_: Some("PathPrefix".into()),
                            value: Some("/v1".into()),
                        }),
                    }],
                    backend_refs: vec![BackendRef {
                        name: "svc".into(),
                        port: Some(443),
                        namespace: None,
                    }],
                }],
            },
        };
        let desired = httproute_to_desired(&view);
        assert_eq!(desired.routes[0].hosts, vec!["api.example.com"]);
        assert_eq!(desired.upstreams[0].scheme, "https");
    }
}
