//! Thin PulseGW Admin API client.

use anyhow::{anyhow, Context, Result};
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE};
use serde::{Deserialize, Serialize};
use tracing::{debug, info};

#[derive(Clone)]
pub struct AdminClient {
    http: reqwest::Client,
    base: String,
    token: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct UpstreamNode {
    pub host: String,
    pub port: u16,
    #[serde(default = "one")]
    pub weight: u32,
}

fn one() -> u32 {
    1
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Upstream {
    pub id: String,
    pub nodes: Vec<UpstreamNode>,
    #[serde(default = "http")]
    pub scheme: String,
    #[serde(default = "rr")]
    pub lb: String,
    #[serde(default)]
    pub health_check: Option<serde_json::Value>,
    #[serde(default)]
    pub circuit_breaker: Option<serde_json::Value>,
    #[serde(default)]
    pub hash_on: Option<String>,
    #[serde(default)]
    pub sticky_cookie: Option<String>,
}

fn http() -> String {
    "http".into()
}
fn rr() -> String {
    "round_robin".into()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Route {
    pub id: String,
    pub uri: String,
    #[serde(default)]
    pub methods: Vec<String>,
    /// Empty = any host.
    #[serde(default)]
    pub hosts: Vec<String>,
    pub upstream_id: String,
    #[serde(default)]
    pub plugins: Vec<serde_json::Value>,
    #[serde(default)]
    pub priority: i32,
    #[serde(default)]
    pub timeout: Option<serde_json::Value>,
}

impl AdminClient {
    pub fn new(base: impl Into<String>, token: impl Into<String>) -> Result<Self> {
        Ok(Self {
            http: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(15))
                .build()?,
            base: base.into().trim_end_matches('/').to_string(),
            token: token.into(),
        })
    }

    async fn auth_json<T: for<'de> Deserialize<'de>>(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&impl Serialize>,
    ) -> Result<T> {
        let mut req = self
            .http
            .request(method, format!("{}{path}", self.base))
            .header(AUTHORIZATION, format!("Bearer {}", self.token));
        if let Some(b) = body {
            req = req.header(CONTENT_TYPE, "application/json").json(b);
        }
        let res = req.send().await.context("admin request")?;
        let status = res.status();
        let text = res.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(anyhow!("admin {path} → {status}: {text}"));
        }
        if text.is_empty() {
            return serde_json::from_str("null").context("empty body");
        }
        serde_json::from_str(&text).with_context(|| format!("decode {path}: {text}"))
    }

    pub async fn health(&self) -> Result<()> {
        let _: serde_json::Value = self
            .auth_json(reqwest::Method::GET, "/admin/health", None::<&()>)
            .await?;
        Ok(())
    }

    pub async fn list_routes(&self) -> Result<Vec<Route>> {
        self.auth_json(reqwest::Method::GET, "/admin/routes", None::<&()>)
            .await
    }

    pub async fn list_upstreams(&self) -> Result<Vec<Upstream>> {
        self.auth_json(reqwest::Method::GET, "/admin/upstreams", None::<&()>)
            .await
    }

    pub async fn upsert_upstream(&self, upstream: &Upstream) -> Result<()> {
        debug!(id = %upstream.id, "upsert upstream");
        let _: Upstream = self
            .auth_json(reqwest::Method::POST, "/admin/upstreams", Some(upstream))
            .await?;
        Ok(())
    }

    pub async fn upsert_route(&self, route: &Route) -> Result<()> {
        debug!(id = %route.id, "upsert route");
        let _: Route = self
            .auth_json(reqwest::Method::POST, "/admin/routes", Some(route))
            .await?;
        Ok(())
    }

    pub async fn delete_route(&self, id: &str) -> Result<()> {
        info!(id, "delete route");
        let url = format!("{}/admin/routes/{}", self.base, urlencoding_lite(id));
        let res = self
            .http
            .delete(url)
            .header(AUTHORIZATION, format!("Bearer {}", self.token))
            .send()
            .await?;
        if res.status().as_u16() == 404 {
            return Ok(());
        }
        if !res.status().is_success() {
            return Err(anyhow!("delete route {id}: {}", res.status()));
        }
        Ok(())
    }

    pub async fn delete_upstream(&self, id: &str) -> Result<()> {
        info!(id, "delete upstream");
        let url = format!("{}/admin/upstreams/{}", self.base, urlencoding_lite(id));
        let res = self
            .http
            .delete(url)
            .header(AUTHORIZATION, format!("Bearer {}", self.token))
            .send()
            .await?;
        if res.status().as_u16() == 404 || res.status().as_u16() == 409 {
            return Ok(());
        }
        if !res.status().is_success() {
            return Err(anyhow!("delete upstream {id}: {}", res.status()));
        }
        Ok(())
    }
}

fn urlencoding_lite(s: &str) -> String {
    s.replace('/', "%2F")
}
