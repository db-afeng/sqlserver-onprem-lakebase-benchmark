# Cloudflare (Free plan): tunnel routes, Mesh node, device profile

These scripts read `CLOUDFLARE_API_TOKEN` and `CLOUDFLARE_TUNNEL_TOKEN` from the main checkout's `.env`. They derive the account ID (`a`) and tunnel ID (`t`) from the base64 tunnel token, unless `CLOUDFLARE_ACCOUNT_ID` / `CLOUDFLARE_TUNNEL_ID` are set. No secret is ever on a process's argv: `jq` reads the tokens from its environment (`env.CLOUDFLARE_API_TOKEN`), and curl gets the auth header through a file descriptor. Output is IDs and states only.

```sh
scripts/cloudflare/setup.sh               # idempotent; safe to re-run after any fix
scripts/cloudflare/status.sh              # read-only summary (add --json for machine-readable)
scripts/cloudflare/status.sh connectors   # tunnel connectors: exactly 1, linux_*, or exit 1
scripts/cloudflare/status.sh plan [--json] [--require-billing]   # Free-plan guard (below)
scripts/cloudflare/install-tools.sh       # install the harness copy in <state>/tools/cloudflare
```

**Native-connector guard (docs/02 §8).** `status.sh connectors` and the default mode **exit 1** unless exactly one connector serves `onprem-sqlserver` and its arch is `linux_*` (the Docker cloudflared). They also exit 1 if any `darwin_*` connector is attached, if a cloudflared launchd plist exists (`/Library/LaunchDaemons/com.cloudflare.cloudflared.plist` or `~/Library/LaunchAgents/com.cloudflare.cloudflared.plist`), or if the connections API can't be read. `scripts/onprem.sh preflight`, which `up` runs before touching Docker, uses `connectors --pre-start`. That mode also accepts no connector, because the container may not be running yet, and `up` refuses to start if the check fails. Tests point `CF_NATIVE_PLISTS` at temp files (`scripts/tests/test-native-connector-guard.sh`).

`setup.sh` steps (docs/01 §1):

| # | What | API | Token permission |
|---|---|---|---|
| 0 | Free-plan guard: `status.sh plan --bootstrap`, read-only. Refuses before any write if the account fails it ([Staying on the Free plan](#staying-on-the-free-plan)) | GETs only | the read side of the permissions below |
| 1 | Tunnel `onprem-sqlserver`: `warp-routing.enabled=true` | `PUT /accounts/{a}/cfd_tunnel/{t}/configurations` | Cloudflare Tunnel Write |
| 2 | Route `172.28.0.0/24` → tunnel `onprem-sqlserver` (default virtual network) | `POST /accounts/{a}/teamnet/routes` | Cloudflare Tunnel Write / Cloudflare One Networks Write |
| 3 | Mesh node `sqllb-bench-aws-relay`. Its token goes to `.env` as `CLOUDFLARE_MESH_NODE_TOKEN`, then `scripts/put-mesh-token.sh` copies it to SSM `/sqllb-bench/cloudflare/mesh-node-token`, and the relay enrolls itself | `POST /accounts/{a}/warp_connector`, `GET .../warp_connector/{id}/token` | **Cloudflare One Connector: WARP Write** |
| 4 | Route `10.20.0.0/16` → Mesh node (return path to VPC hosts) | `POST /accounts/{a}/teamnet/routes` | as in 2 |
| 5 | Device profile **`sqllb-bench Mesh nodes`**: matches only `identity.email == "warp_connector@<team>.cloudflareaccess.com"`, precedence 100, Traffic and DNS mode, MASQUE, **include** `100.96.0.0/12` and `172.28.0.0/24`. The default profile (exclude mode, contains `172.16.0.0/12`) is untouched, so laptops behave as before | `POST /accounts/{a}/devices/policy` | Zero Trust Write |
| 6 | WARP-to-WARP (`offramp_warp_enabled=true`); Gateway TCP+UDP proxy and unique device IPs (already on) | `PATCH /accounts/{a}/zerotrust/connectivity_settings`, `PATCH /accounts/{a}/devices/settings` | Zero Trust Write |

State on 2026-12-23 (03:33Z): **all six steps are done.** The first run failed step 3 with `10000 Authentication error`, because the token lacked Cloudflare One Connector: WARP Write. After the human added that permission, a re-run created the node and route, and the relay enrolled within a minute. The native macOS connector has been uninstalled, so the tunnel has exactly one connector (`linux_arm64`). The checklist below stays as the recovery procedure.

## Staying on the Free plan

docs/01 §0 item 8 requires the Cloudflare account to stay on the Free plan. `status.sh plan` checks this. It only sends GET requests and prints IDs, names, counts and states. It never prints tokens, device MACs or serials, or any email except the Mesh identity `warp_connector@<team>.cloudflareaccess.com`.

### The limits that matter here

| What | Free plan | This account (2026-12-23) | Source |
|---|---|---|---|
| Users | 50, $0 | 0 seats | [Zero Trust plans][plans] |
| Not in Free | Remote Browser Isolation, dedicated egress IPs, Logpush (to a SIEM or cloud storage), proxy endpoints for PAC files | none of them | [Zero Trust plans][plans] |
| Log retention | Access, DNS, Network and HTTP logs: 24 hours. DEX logs: 7 days. Admin logs: 18 months | — | [Logs][logs] |
| Tunnels | 1,000 per account. Active `cloudflared` replicas: 25 per tunnel | 1 tunnel, 1 connector (we require exactly 1: docs/02 §8) | [Account limits][limits] |
| Mesh nodes | 50 per account (up from 10 when WARP Connector became Mesh) | 1 | [Account limits][limits], [Mesh changelog][mesh] |
| Routes (CIDR and hostname) | 50,000 per account, shared by Tunnel and Mesh | 2 CIDR, 0 hostname | [Account limits][limits] |
| DEX tests | 10 on Free | 0 | [Account limits][limits] |
| Access applications | 500 | 0 | [Account limits][limits] |

[Private-network routes][privnet] (`172.28.0.0/24` → the tunnel) and Mesh routes (`10.20.0.0/16` → the relay) are the only Zero Trust features this benchmark uses. The plans page lists antivirus scanning and TLS 1.3 inspection as included in Free. The guard still requires both to be unset, because nothing here uses them, and keeping them off makes any change to the account show up.

[plans]: https://www.cloudflare.com/plans/zero-trust-services/
[limits]: https://developers.cloudflare.com/cloudflare-one/account-limits/
[mesh]: https://developers.cloudflare.com/changelog/post/2026-04-14-cloudflare-mesh/
[logs]: https://developers.cloudflare.com/cloudflare-one/insights/logs/
[privnet]: https://developers.cloudflare.com/cloudflare-one/networks/connectors/cloudflare-tunnel/private-net/

### What `status.sh plan` checks

| Check | Passes when |
|---|---|
| `subscriptions` | Every subscription is rate plan `teams_free` (Zero Trust Free) at price 0, with nothing else; billing is then `free`. Anything else makes billing `paid` and fails. HTTP 403 (this token) makes billing `unknown`; the check itself passes |
| `seats` | Fewer than 50 users hold an `access_seat` or `gateway_seat`. A warning is printed at 45 or more. We expect 0 |
| `tunnel`, `tunnel_connectors` | Exactly 1 tunnel, `onprem-sqlserver` (the one in the tunnel token), healthy, with exactly 1 active connector of arch `linux_*` |
| `mesh_node`, `mesh_stale_nodes` | Exactly 1 Mesh node, `sqllb-bench-aws-relay`, healthy. Exactly 1 active Mesh registration (identity `warp_connector@…`), and it is the node's connected client. Anything else is stale (see below) |
| `routes` | Exactly `172.28.0.0/24` → `onprem-sqlserver` and `10.20.0.0/16` → `sqllb-bench-aws-relay`, and no hostname routes |
| `device_identities` | Every enrolled device's identity is `warp_connector@<team>.cloudflareaccess.com`. Other identities are counted but never printed |
| `device_profiles` | Exactly the default profile and `sqllb-bench Mesh nodes` |
| `zones`, `proxy_endpoints`, `infrastructure_targets`, `access_apps`, `dex_tests`, `gateway_egress_rules` | All 0. `zones` counts only the zones this token can read |
| `gateway_browser_isolation`, `gateway_antivirus`, `gateway_tls_decryption` | Unset or off in the Gateway settings |
| `logpush_jobs` | 0 when readable. This token gets HTTP 403, which is reported as `unknown (HTTP 403)` and doesn't count as a failure |

**Exit codes**
- **0**: every check passed. Billing `unknown` is allowed, with a warning on stderr.
- **1**: a check failed. That includes any API error other than the 403 on subscriptions or Logpush.
- **2**: only with `--require-billing`, when billing is `unknown` and nothing failed.

`--json` prints exactly one object on stdout: `{"ok", "measured_utc", "billing", "checks": [{"name", "ok", "expected", "actual", "detail"}]}`. `expected`, `actual` and `detail` are strings, and `ok` is true exactly when the exit code is 0.

**Who runs it**
- **The harness**, before every run: `<state>/tools/cloudflare/status.sh plan --json`, strict.
- **`scripts/onprem.sh preflight`** (and so `up`): `plan --pre-start`. The Docker cloudflared and the relay may not be running yet, so no connector and any tunnel or Mesh status are fine. Everything else is strict.
- **`setup.sh`**, before its first write: `plan --bootstrap` (below).

### Bootstrap: `setup.sh` on an account that isn't set up yet

On a new account, `setup.sh` creates the Mesh node, both routes and the Mesh device profile. The strict check would fail on each of them, and on the connector and relay, which aren't running yet. So `--bootstrap` works like this:

- **While any of those four resources doesn't exist yet** (`account_state: bootstrap`), the missing ones may be absent and nothing needs to be running: no connector, and the Mesh node may be unenrolled or offline. Whatever does exist must still be right. The checks stay strict for subscriptions, seats, a second tunnel, connector or Mesh node, any route outside the two sqllb-bench CIDRs, a Mesh registration with no node (stale), a non-Mesh device, any other device profile, and every paid-feature tripwire.
- **Once all four exist** (`account_state: fully set up`), every check is strict, so `setup.sh` refuses on any violation before it writes anything. That includes a stopped `sqllb-cloudflared` and a down relay. Start them first (`scripts/onprem.sh up`; the relay enrolls itself) or fix the FAIL, then re-run.

For a new account: create the tunnel `onprem-sqlserver` in the dashboard and put its token in `.env`. Then run `setup.sh`, which passes its guard in bootstrap mode. Next, run `scripts/onprem.sh up` and wait for the relay to enroll. Finally, `status.sh plan` must exit 0 in strict mode.

### The harness copy

`scripts/cloudflare/install-tools.sh` copies `status.sh`, `lib.sh` and `scripts/lib/env.sh` (the `.env` parser) into `<state>/tools/cloudflare/`. It also writes `MAIN_CHECKOUT`, which holds the main checkout's path, and `MANIFEST`, which holds the source commit and the sha256 of each file. `<state>/tools/cloudflare/status.sh plan --json` then runs from any cwd: `env.sh` reads `MAIN_CHECKOUT` and loads `<main checkout>/.env`. Re-run the installer after changing any of the three scripts.

### API token hygiene

- The token in `.env` (`CLOUDFLARE_API_TOKEN`) is a user token scoped to this account, holding the permissions in the `setup.sh` table above. **Never give it Billing Edit or Account Settings Edit.** With either, a script could change the plan or buy a subscription. Its HTTP 403s on the account, subscriptions, billing and members are expected. (Billing *Read* would let `subscriptions` report `free` rather than `unknown`. That is optional and the human's call; never grant the Edit permissions.)
- **Agents never use `cf auth login` OAuth sessions.** Such a session carries the human's own rights, and it can activate subscriptions. Agents use only the scoped token, through `scripts/cloudflare/lib.sh`, which keeps the token off argv.

### Terms and labels to watch

- Cloudflare's updated [Self-Serve Subscription Agreement](https://www.cloudflare.com/terms-update/) takes effect on **2027-01-15** for customers on standard terms ([announcement](https://blog.cloudflare.com/terms-and-privacy-policy-update)). It covers usage-based billing and says Beta Services "are intended for testing purposes only" and may be discontinued. Nothing in this setup is usage-billed. Re-read the terms before that date, and run `status.sh plan` after it.
- **Mesh is still labelled beta for Free accounts.** The relay could stop working or change without notice. `mesh_node` (healthy) and `scripts/e2e/path-check.sh` would show it.

### Removing a stale Mesh node after replacing the relay

When the relay EC2 is replaced, the new instance enrolls itself with the same token from SSM and becomes the node's connected client. The old instance's device registration stays behind. `mesh_stale_nodes` then fails with `stale: registration <id> (last seen <time>)`, and the harness won't run.

1. Make sure the new relay is up: `status.sh plan` shows `mesh_node: sqllb-bench-aws-relay (healthy)` and `1 connected client`.
2. Delete the stale registration it names, either in the dashboard or through the API with the repo helper, which keeps the token off argv:
   - Dashboard: one.dash.cloudflare.com → **Team & Resources → Devices**, select the device with the old *last seen* time → **Delete**.
   - API:
     ```sh
     bash -c '. scripts/cloudflare/lib.sh && cf_init && cf DELETE "acct:devices/registrations/<registration id>" >/dev/null && echo deleted'
     ```
     This needs the token's Zero Trust write permission.
3. If a second Mesh **node** was created as well (`mesh_node: 2 Mesh nodes`), delete the extra one under **Networking → Mesh**, or `DELETE /accounts/{a}/warp_connector/{id}` the same way. Then re-run `setup.sh` so `10.20.0.0/16` points at `sqllb-bench-aws-relay`.
4. Re-run `status.sh plan`; it must exit 0.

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
