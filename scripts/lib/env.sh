# shellcheck shell=bash
# Shared helpers: locate the main checkout's .env and load selected keys from it
# without executing it, printing values, or putting values on argv.
#
#   . scripts/lib/env.sh
#   env_load CLOUDFLARE_API_TOKEN MSSQL_SA_PASSWORD   # exports only these keys
#   env_set  SOME_KEY "$value"                         # replace-or-append, never echoes
#
# ENV_FILE overrides the location. Default: <main checkout>/.env, where the main
# checkout is the parent of `git rev-parse --git-common-dir` (works from any worktree).
# An installed copy (scripts/cloudflare/install-tools.sh) has no checkout around
# it; a MAIN_CHECKOUT file next to this file names the main checkout instead.

if [ -f "$(dirname "${BASH_SOURCE[0]}")/MAIN_CHECKOUT" ]; then
  IFS= read -r SQLLB_REPO_ROOT <"$(dirname "${BASH_SOURCE[0]}")/MAIN_CHECKOUT"
else
  SQLLB_REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
fi
export SQLLB_REPO_ROOT

if [ -z "${ENV_FILE:-}" ]; then
  _common="$(git -C "$SQLLB_REPO_ROOT" rev-parse --path-format=absolute --git-common-dir 2>/dev/null || true)"
  if [ -n "$_common" ]; then
    ENV_FILE="$(dirname "$_common")/.env"
  else
    ENV_FILE="$SQLLB_REPO_ROOT/.env"
  fi
  unset _common
fi
export ENV_FILE

: "${SQLLB_STATE_DIR:=$(dirname "$(dirname "$(git -C "$SQLLB_REPO_ROOT" rev-parse --path-format=absolute --git-common-dir 2>/dev/null || echo "$SQLLB_REPO_ROOT/.git")")")/sqllb-bench-state}"
export SQLLB_STATE_DIR

: "${AWS_PROFILE_BENCH:=aws-sandbox-field-eng_databricks-sandbox-admin}"
: "${AWS_REGION_BENCH:=us-west-2}"
export AWS_PROFILE_BENCH AWS_REGION_BENCH

# env_get KEY -> prints the value of KEY from $ENV_FILE to stdout (for capture
# into a variable only: `v="$(env_get KEY)"`). Strips one layer of quotes.
env_get() {
  local key="$1" line val
  [ -f "$ENV_FILE" ] || return 1
  while IFS= read -r line || [ -n "$line" ]; do
    case "$line" in
      "$key="*)
        val="${line#"$key"=}"
        val="${val%$'\r'}"
        case "$val" in
          \"*\") val="${val#\"}"; val="${val%\"}" ;;
          \'*\') val="${val#\'}"; val="${val%\'}" ;;
        esac
        printf '%s' "$val"
        return 0
        ;;
    esac
  done <"$ENV_FILE"
  return 1
}

# env_load KEY... -> exports each KEY found in $ENV_FILE (empty values are exported as empty).
env_load() {
  local k v
  for k in "$@"; do
    v="$(env_get "$k" || true)"
    printf -v "$k" '%s' "$v"
    export "${k?}"
  done
}

# env_require KEY... -> fails if any KEY is unset/empty after env_load.
env_require() {
  local k missing=0
  for k in "$@"; do
    if [ -z "${!k:-}" ]; then
      echo "missing $k in $ENV_FILE" >&2
      missing=1
    fi
  done
  return "$missing"
}

# env_set KEY VALUE -> replace KEY's line in $ENV_FILE, or append it. The value
# is passed via the environment to a python helper (not argv) and never echoed.
env_set() {
  local key="$1"
  _SQLLB_ENV_VAL="$2" _SQLLB_ENV_KEY="$key" python3 -I - "$ENV_FILE" <<'PY'
import os, sys, tempfile
path = sys.argv[1]
key = os.environ["_SQLLB_ENV_KEY"]
val = os.environ["_SQLLB_ENV_VAL"]
lines = open(path).read().splitlines() if os.path.exists(path) else []
out, done = [], False
for line in lines:
    if line.startswith(key + "="):
        if not done:
            out.append(f"{key}={val}")
            done = True
        continue
    out.append(line)
if not done:
    out.append(f"{key}={val}")
d = os.path.dirname(path) or "."
fd, tmp = tempfile.mkstemp(dir=d, prefix=".env.tmp.")
with os.fdopen(fd, "w") as f:
    f.write("\n".join(out) + "\n")
os.chmod(tmp, 0o600)
os.replace(tmp, path)
PY
  echo "set $key in $ENV_FILE" >&2
}

# gen_password -> prints a strong random password that satisfies the SQL Server
# policy (upper, lower, digit, symbol) and is safe in .env, URLs and JDBC strings.
gen_password() {
  python3 -I -c '
import secrets, string
alpha = string.ascii_letters + string.digits
while True:
    core = "".join(secrets.choice(alpha) for _ in range(28))
    if any(c.islower() for c in core) and any(c.isupper() for c in core) and any(c.isdigit() for c in core):
        break
print(core[:14] + "-" + core[14:] + "_9", end="")
'
}

# aws_json ARGS... < json -> runs `aws ARGS --cli-input-json file://<tmp>` with the
# JSON from stdin. The temp file is 0600 in a private mktemp dir and removed right
# after, so secret values never appear on argv. (This AWS CLI build can't read
# file:///dev/stdin.) Profile/region come from AWS_PROFILE_BENCH/AWS_REGION_BENCH.
aws_json() {
  local d rc=0
  d="$(umask 077 && mktemp -d)"
  (umask 077 && cat >"$d/in.json")
  aws --profile "$AWS_PROFILE_BENCH" --region "$AWS_REGION_BENCH" "$@" --cli-input-json "file://$d/in.json" || rc=$?
  rm -rf "$d"
  return "$rc"
}
