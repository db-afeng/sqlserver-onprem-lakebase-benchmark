#!/usr/bin/env bash
# shellcheck disable=SC2016 # eval assertions are single-quoted on purpose: they expand when evaluated
# No secret value may appear on any process's argv (docs/02 §1). Runs the
# scripts that handle secrets with random sentinel values and checks the argv
# of every exec'd tool (logged by the PATH wrappers in lib.sh), while also
# checking that each secret still reached its destination (AWS CLI input
# file, curl header fd). Hermetic: fake aws/curl, fake .env.
# shellcheck source=lib.sh
. "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

LINUX="$(connections_json linux_arm64)"

echo "put-mesh-token.sh"
: >"$ARGV_LOG"; : >"$CAPTURE/aws-input.json"
run "$REPO/scripts/put-mesh-token.sh"
expect "exits 0" [ "$RC" = 0 ]
expect_argv_clean "no secret on any argv"
expect "token delivered to aws via the input file" grep -qF -- "\"Value\":\"$S_MESH\"" <(jq -c . "$CAPTURE/aws-input.json")
expect "input file removed afterwards" eval '! [ -e "$(tail -1 "$CAPTURE/aws-input-paths")" ]'

echo "onprem.sh secrets (update path, then create path)"
for rc in 0 1; do
  : >"$ARGV_LOG"; : >"$CAPTURE/aws-input.json"
  FAKE_DESCRIBE_RC=$rc run "$REPO/scripts/onprem.sh" secrets
  path=update; [ "$rc" = 1 ] && path=create
  expect "$path: exits 0" [ "$RC" = 0 ]
  expect_argv_clean "$path: no secret on any argv"
  expect "$path: both passwords delivered inside SecretString" eval \
    'jq -rs "map(.SecretString | fromjson | .password) | sort | join(\" \")" "$CAPTURE/aws-input.json" | grep -qxF -- "$(printf "%s\n" "$S_READER" "$S_WRITER" | sort | paste -sd" " -)"'
done

echo "Cloudflare API calls (status.sh connectors)"
: >"$ARGV_LOG"; : >"$CAPTURE/curl-headers"
FAKE_CONNECTIONS="$LINUX" run "$REPO/scripts/cloudflare/status.sh" connectors
expect "exits 0" [ "$RC" = 0 ]
expect_argv_clean "no API token / tunnel token / tunnel secret on any argv"
expect "API token delivered as the Authorization header (fd)" grep -qxF -- "Authorization: Bearer $S_API" "$CAPTURE/curl-headers"
expect "account/tunnel ids decoded from the tunnel token" grep -qF 'https://api.cloudflare.com/client/v4/accounts/acct-test/cfd_tunnel/tun-test/connections' "$ARGV_LOG"

finish
