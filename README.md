# Arco Relay

The relay matches two outbound WebSockets and forwards bounded binary ciphertext. It links no Arco Core, agent, desktop or Noise implementation. Run it as a dedicated unprivileged user on the same machine as a trusted TLS terminator. This build binds only to loopback. A public plaintext listener is refused.

## Build and configure

From the repository root, run `cargo build --locked --release -p arco-relay`. In a private terminal, run the following once for each host.

```text
target/release/arco-relay generate-key
```

1. On the relay server, add the verifier line under the first heading to `/etc/arco-relay/hosts.toml`. Restrict both configuration files to the service owner. Start or restart the relay after replacing verifiers.
2. On the Windows host, open **Settings → Remote access**. Enter the public **Relay address**, for example `relay.example.org:50000`, and paste the complete **Access key** beginning with `ark_` from the second heading. Choose **Connect**. Use the public TLS port, which defaults to 443 if omitted.
3. Once connected, [pair each device](https://github.com/PPBOND/arco/blob/main/docs/remote.md#relay) using a fresh temporary invitation. Only the host needs the access key.

An access key is 69 characters including its prefix. The command refuses redirected output. Keep keys out of URLs, logs, shell history, clipboard history and screenshots. To rotate a key, generate a new one, replace the old verifier on the server and update the host. Keep the verifier line on the server.

Save the following as `/etc/arco-relay/relay.toml`, replacing the example origins. Use an empty array if browser access is unnecessary. Origins are canonical HTTPS origins without a trailing slash.

```toml
listen = "127.0.0.1:8787"
management = "127.0.0.1:8788"
public_origin = "https://relay.example.org"
web_origins = ["https://web.example.org"]
host_verifiers_file = "/etc/arco-relay/hosts.toml"
max_sockets = 96
max_circuits = 32
```

Run `target/release/arco-relay /etc/arco-relay/relay.toml`. Check `curl -f http://127.0.0.1:8788/ready` and `curl -f http://127.0.0.1:8788/live` on the relay machine. Omit `management` to disable both probes. Never proxy that port. Configure the proxy to overwrite client address headers, reject requests over the header budget, disable buffering and avoid logging credentials. Here is a minimal nginx server block for a dedicated hostname, with a certificate and key already provisioned. Use a dedicated service host with no untrusted local users.

```nginx
server {
    listen 443 ssl;
    server_name relay.example.org;
    ssl_certificate /etc/nginx/relay-fullchain.pem;
    ssl_certificate_key /etc/nginx/relay-key.pem;
    ssl_protocols TLSv1.2 TLSv1.3;
    client_header_timeout 5s;
    client_header_buffer_size 1k;
    large_client_header_buffers 2 4k;
    access_log off;
    error_log /dev/null crit;
    location ~ ^/v1/(control|connect|accept)$ {
        if ($http_host != "relay.example.org") { return 403; }
        if ($args != "") { return 400; }
        proxy_pass http://127.0.0.1:8787;
        proxy_http_version 1.1;
        proxy_set_header Host $http_host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection "upgrade";
        proxy_set_header Sec-WebSocket-Extensions "";
        proxy_buffering off;
        proxy_read_timeout 120s;
        proxy_send_timeout 120s;
    }
    location / { return 404; }
}
```

Use the system trust store on Windows, iOS and Linux. Android currently accepts public WebPKI roots only. Never turn off certificate checks. The relay emits aggregate activity, admission, error, saturation, match and forwarded byte counters at startup, every minute and on shutdown. SIGTERM stops new accepts and allows up to ten seconds to drain. Restrict proxy status and process monitoring to the operator. Production rollout still requires load, failure and soak validation.

## Start a headless host

On the host, check out [Arco](https://github.com/PPBOND/arco) and run `cargo build --locked --release -p arco-cli --features codex` there. Use the adapter features for the agents installed there. The headless console retains its original file importer. For this console only, run `arco-relay generate-slot --origin https://relay.example.org` with the public origin in a private terminal. Install its verifier on the server and transfer the second output line containing the private configuration securely to an owner-only temporary file on the host. Use the generated name from that file in place of `office` below.

1. Run `target/release/arco serve --relay-console` in a private interactive terminal. The console uses the authenticated in-process desktop connector. It refuses redirected input and output.
2. Enter `configure /private/host.json`. After successful import remove the temporary file. Only the profile name is returned. Protect the host home and avoid restoring old grants from backups.
3. Enter `start office`. Check `status` until `relayOnline` is true. A supervisor retries transient connection failures. Use `stop` to disable access and clear the resume selection.
4. Enter `invite office`. Paste the returned `ARCO1.` value into the intended controller. The package expires in ten minutes or when replaced. Verify the HTTPS origin before connecting.
5. Check `status`. Compare all five fingerprint groups on both screens. Within sixty seconds enter `approve INVITATION_ID` or `deny INVITATION_ID` using the ID from `relayPairing`. A mismatch must be denied. Pairing and ordinary RPC use separate Noise sessions.
6. Enter `status` to inspect the device list. Enter `revoke DEVICE_ID` to remove a grant with its full `relay:` prefix. Verify the removal before stopping. A failed durable revoke stops access. Repair storage and re-enable the profile in the same process to retry persistence.

## Controller protocol

All endpoints use subprotocol `arco.relay.v1`. See the [wire contract](https://github.com/PPBOND/arco/blob/main/docs/design/relay/arco_relay_analysis.md) and [method catalogue](https://github.com/PPBOND/arco/blob/main/docs/API.md). The current implementation uses one main RPC circuit and rejects the optional read lane. After encrypted acceptance send `app.hello` without a `session` field within four seconds. Check `remoteClient`, protocol version and `relayActionsV1`. Relay `threads.open` returns the regular snapshot plus `incarnation`, `turnId` and `pendingActions`. Refresh `threads.relayActions` on relevant thread events. Send `incarnation` and `actionId` with `threads.respond`, and `incarnation` and `turnId` with `threads.interrupt`. Never automatically replay either action. Use receipt-only recovery after an unknown send outcome. On `response_too_large`, reduce a read page or reconcile a mutation before any further action.
