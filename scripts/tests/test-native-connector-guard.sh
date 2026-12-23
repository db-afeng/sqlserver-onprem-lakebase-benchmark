#!/usr/bin/env bash
# shellcheck disable=SC2016 # eval assertions are single-quoted on purpose: they expand when evaluated
# The Docker cloudflared must be the tunnel's only connector (docs/02 §8):
# status.sh connectors (and the default mode) must exit non-zero when a native
# macOS connector is attached or its launchd plist exists, and onprem.sh up
# must refuse before it touches Docker. Hermetic: fake Cloudflare API, fake
# docker, plist paths in a temp dir (see lib.sh).
# shellcheck source=lib.sh
. "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

STATUS="$REPO/scripts/cloudflare/status.sh"
ONPREM="$REPO/scripts/onprem.sh"
LINUX="$(connections_json linux_arm64)"
BOTH="$(connections_json linux_arm64 darwin_arm64)"
FAILING="$T/connections-fail.json"
echo '{"success":false,"errors":[{"code":10000,"message":"Authentication error"}],"result":null}' >"$FAILING"
mkdir -p "$T/plists"

echo "status.sh connectors"
FAKE_CONNECTIONS="$LINUX" run "$STATUS" connectors
expect "only the Docker connector, no plist -> exit 0" [ "$RC" = 0 ]

FAKE_CONNECTIONS="$BOTH" run "$STATUS" connectors
expect "darwin_* connector attached -> exit 1" [ "$RC" = 1 ]
expect "  ... says why and how to fix" eval 'has "REFUSE: a native macOS connector" && has "sudo cloudflared service uninstall"'

touch "$T/plists/launchdaemon.plist"
FAKE_CONNECTIONS="$LINUX" run "$STATUS" connectors
expect "LaunchDaemons plist present (no darwin connector) -> exit 1" [ "$RC" = 1 ]
expect "  ... names the plist" has "REFUSE: native cloudflared launchd service is installed: $T/plists/launchdaemon.plist"
rm "$T/plists/launchdaemon.plist"

touch "$T/plists/launchagent.plist"
FAKE_CONNECTIONS="$LINUX" run "$STATUS" connectors
expect "user LaunchAgents plist present -> exit 1" [ "$RC" = 1 ]
rm "$T/plists/launchagent.plist"

FAKE_CONNECTIONS="$FAILING" run "$STATUS" connectors
expect "connections API unreadable -> exit 1 (unknown is not a pass)" [ "$RC" = 1 ]

echo "status.sh (default mode)"
FAKE_CONNECTIONS="$LINUX" run "$STATUS"
expect "healthy -> exit 0" [ "$RC" = 0 ]
FAKE_CONNECTIONS="$BOTH" run "$STATUS"
expect "darwin_* connector -> exit 1" [ "$RC" = 1 ]

echo "onprem.sh up / preflight"
rm -f "$CAPTURE/DOCKER_CALLED"
FAKE_CONNECTIONS="$BOTH" run "$ONPREM" up
expect "up with a darwin_* connector -> refuses (non-zero)" [ "$RC" != 0 ]
expect "  ... before touching Docker" docker_not_called
expect "  ... and points to the README uninstall steps" eval 'has "REFUSING to start" && has "scripts/cloudflare/README.md, section C"'

touch "$T/plists/launchdaemon.plist"
FAKE_CONNECTIONS="$LINUX" run "$ONPREM" up
expect "up with the launchd plist installed -> refuses" [ "$RC" != 0 ]
expect "  ... before touching Docker" docker_not_called
rm "$T/plists/launchdaemon.plist"

FAKE_CONNECTIONS="$LINUX" run "$ONPREM" preflight
expect "preflight when clean -> exit 0, Docker untouched" eval '[ "$RC" = 0 ] && docker_not_called'

finish
