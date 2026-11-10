# Remote access (SEC-004)

QuantLab listens on `127.0.0.1` by default. Keep it that way unless you need another device to reach it.
The safer way to reach it from elsewhere is a private tunnel (WireGuard, Tailscale, SSH port forwarding) to the
loopback address; then none of the settings below are needed.

To listen on a network address, all of this is required in `quantlab.toml`:

```toml
[server]
host = "192.168.1.20"       # the address to listen on
remote_access = true
tls_cert = "C:/certs/quantlab.crt"
tls_key = "C:/certs/quantlab.key"
allowed_hosts = ["quantlab.example.internal"]   # host names browsers will use
```

What QuantLab enforces:

- It refuses to start on a non-loopback address without `remote_access = true` and a TLS certificate and key.
- Every request needs the API token; after 20 failed attempts from one address in 5 minutes that address gets HTTP 429.
- Only the listed host names are accepted, and the WebSocket refuses other origins.
- `quantlab live activate` refuses to run while `remote_access` is on.

What it does not do: there is one token and no user accounts, the certificate is yours to obtain and renew, and the
failed-attempt counter resets when the server restarts. Do not expose QuantLab directly to the internet.

Rotate the token after any suspected exposure: `quantlab api token --rotate`.
