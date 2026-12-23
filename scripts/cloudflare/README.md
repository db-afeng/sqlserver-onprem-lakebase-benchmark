# Cloudflare (Free plan): tunnel routes, Mesh node, device profile

These scripts read `CLOUDFLARE_API_TOKEN` and `CLOUDFLARE_TUNNEL_TOKEN` from the main checkout's `.env`. They derive the account ID (`a`) and tunnel ID (`t`) from the base64 tunnel token, unless `CLOUDFLARE_ACCOUNT_ID` / `CLOUDFLARE_TUNNEL_ID` are set. No secret is ever on a process's argv: `jq` reads the tokens from its environment (`env.CLOUDFLARE_API_TOKEN`), and curl gets the auth header through a file descriptor. Output is IDs and states only.

```sh
scripts/cloudflare/setup.sh             # idempotent; safe to re-run after any fix
scripts/cloudflare/status.sh            # read-only summary (add --json for machine-readable)
scripts/cloudflare/status.sh connectors # tunnel connectors (should be exactly 1, linux_*)
```

**Native-connector guard (docs/02 §8).** `status.sh connectors` and the default mode **exit 1** if any `darwin_*` connector is attached to `onprem-sqlserver`, if a cloudflared launchd plist exists (`/Library/LaunchDaemons/com.cloudflare.cloudflared.plist` or `~/Library/LaunchAgents/com.cloudflare.cloudflared.plist`), or if the connections API can't be read. `scripts/onprem.sh up` runs this check before touching Docker and refuses to start if it fails. Tests point `CF_NATIVE_PLISTS` at temp files (`scripts/tests/test-native-connector-guard.sh`).

`setup.sh` steps (docs/01 §1):

| # | What | API | Token permission |
|---|---|---|---|
| 1 | Tunnel `onprem-sqlserver`: `warp-routing.enabled=true` | `PUT /accounts/{a}/cfd_tunnel/{t}/configurations` | Cloudflare Tunnel Write |
| 2 | Route `172.28.0.0/24` → tunnel `onprem-sqlserver` (default virtual network) | `POST /accounts/{a}/teamnet/routes` | Cloudflare Tunnel Write / Cloudflare One Networks Write |
| 3 | Mesh node `sqllb-bench-aws-relay`. Its token goes to `.env` as `CLOUDFLARE_MESH_NODE_TOKEN`, then `scripts/put-mesh-token.sh` copies it to SSM `/sqllb-bench/cloudflare/mesh-node-token`, and the relay enrolls itself | `POST /accounts/{a}/warp_connector`, `GET .../warp_connector/{id}/token` | **Cloudflare One Connector: WARP Write** |
| 4 | Route `10.20.0.0/16` → Mesh node (return path to VPC hosts) | `POST /accounts/{a}/teamnet/routes` | as in 2 |
| 5 | Device profile **`sqllb-bench Mesh nodes`**: matches only `identity.email == "warp_connector@<team>.cloudflareaccess.com"`, precedence 100, Traffic and DNS mode, MASQUE, **include** `100.96.0.0/12` and `172.28.0.0/24`. The default profile (exclude mode, contains `172.16.0.0/12`) is untouched, so laptops behave as before | `POST /accounts/{a}/devices/policy` | Zero Trust Write |
| 6 | WARP-to-WARP (`offramp_warp_enabled=true`); Gateway TCP+UDP proxy and unique device IPs (already on) | `PATCH /accounts/{a}/zerotrust/connectivity_settings`, `PATCH /accounts/{a}/devices/settings` | Zero Trust Write |

State on 2026-12-23 (03:33Z): **all six steps are done.** The first run failed step 3 with `10000 Authentication error`, because the token lacked Cloudflare One Connector: WARP Write. After the human added that permission, a re-run created the node and route, and the relay enrolled within a minute. The native macOS connector has been uninstalled, so the tunnel has exactly one connector (`linux_arm64`). The checklist below stays as the recovery procedure.

## Human checklist (completed 2026-12-23; use again if the token or node is recreated)

### A. Let the script create the Mesh node (preferred)
1. dash.cloudflare.com → **My Profile → API Tokens**. It's a user token, as `GET /user/tokens/verify` shows. Edit the token stored in `.env` as `CLOUDFLARE_API_TOKEN`.
2. Add the account permission **Cloudflare One Connector: WARP → Edit**. If the UI lists it under its newer name, **Cloudflare One Connectors → Edit**. Save. The token value doesn't change.
3. Run `scripts/cloudflare/setup.sh`. It creates the node, stores its token in `.env` and SSM, and adds the `10.20.0.0/16` route. The relay's `sqllb-mesh-enroll.service` picks up the SSM token within 30 s.
4. Verify with `scripts/cloudflare/status.sh` (the mesh node shows `healthy`), then run `scripts/e2e/path-check.sh`.

### B. Or create it in the dashboard
1. one.dash.cloudflare.com → **Networking → Mesh → Add participant → Add node**. Name: `sqllb-bench-aws-relay`. **Create node**, choose **Linux**.
2. Copy only the token from the `warp-cli --accept-tos connector new <TOKEN>` line. Don't run the command; the relay enrolls itself. Add it to the main checkout's `.env` as `CLOUDFLARE_MESH_NODE_TOKEN=<TOKEN>`.
3. Run `scripts/put-mesh-token.sh`.
4. Open the node's **Routes** tab → **Add route** → `10.20.0.0/16`, default virtual network, description `sqllb-bench: AWS benchmark VPC behind Mesh relay`. Or re-run `scripts/cloudflare/setup.sh`, which finds the node by name and adds the route.
5. Verify as in A.4.

### C. Stop the native macOS cloudflared (required)
A root launchd service, `/Library/LaunchDaemons/com.cloudflare.cloudflared.plist`, runs `/opt/homebrew/bin/cloudflared tunnel run --token-file "/Library/Application Support/com.cloudflare.cloudflared/token"` (arch `darwin_arm64`). It serves the same tunnel as the Docker connector. It can't reach `172.28.0.10`, so Cloudflare would blackhole the flows it sends there. Remove it:
```sh
sudo cloudflared service uninstall
# or, to keep the plist but stop it until the next reboot:
#   sudo launchctl bootout system /Library/LaunchDaemons/com.cloudflare.cloudflared.plist
scripts/cloudflare/status.sh connectors   # expect exit 0 and exactly 1 connector, arch linux_arm64
```

## Notes
- Within a virtual network, one CIDR maps to exactly one tunnel or Mesh node. `172.28.0.0/24` belongs to the tunnel and `10.20.0.0/16` to the Mesh node.
- Mesh nodes must use MASQUE (set in the profile). Without it, CIDR routes behind the node and high availability don't work.
- Teardown: delete the two routes (`DELETE /accounts/{a}/teamnet/routes/{id}`), the Mesh node (`DELETE /accounts/{a}/warp_connector/{id}`) and the device profile (`DELETE /accounts/{a}/devices/policy/{id}`). Turn `offramp_warp_enabled` back off if nothing else needs it. Then delete SSM `/sqllb-bench/cloudflare/mesh-node-token`.
