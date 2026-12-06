# PulseGW-Ingress

Kubernetes controller that watches **Ingress** (`ingressClassName: pulsegw`) and optionally **Gateway API HTTPRoute**, then syncs routes/upstreams into the PulseGW Admin API.

## How it works

1. Lists Ingress (and HTTPRoute) on a resync interval (default 30s).
2. Translates each path/backend into managed PulseGW objects with ids prefixed `k8s.`.
3. Upserts into Admin API; deletes orphaned managed objects.

## Run locally

```bash
export PULSEGW_ADMIN_URL=http://127.0.0.1:9180
export PULSEGW_ADMIN_TOKEN="$(openssl rand -hex 32)"   # must match gateway admin token
export INGRESS_CLASS=pulsegw
cargo run
```

Requires a kubeconfig (or in-cluster SA).

## Helm

Chart: [`charts/pulsegw-ingress`](charts/pulsegw-ingress).

```bash
helm upgrade --install pulsegw-ingress ./charts/pulsegw-ingress \
  --set admin.url=http://pulsegw.default.svc:9180 \
  --set admin.token="$PULSEGW_ADMIN_TOKEN"
```

## Example Ingress

```yaml
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: demo
spec:
  ingressClassName: pulsegw
  rules:
    - http:
        paths:
          - path: /get
            pathType: Prefix
            backend:
              service:
                name: httpbin
                port:
                  number: 80
```

## License

Apache-2.0
