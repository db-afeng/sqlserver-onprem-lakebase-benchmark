#!/usr/bin/env bash
# Build and push the self-managed Kafka Connect image (Dockerfile next to this script).
#
#   infra/stacks/capture-msk/connect-image/build.sh [TAG]      default TAG: kc3.9.2-dbz3.8.0.Final-r1
#
# Needs the ECR repo from the capture-msk stack (terraform output ecr_repository_url, or
# ECR_REPO=<url>). Builds linux/arm64 (Fargate Graviton) and pushes <repo>:<TAG>.
# Writes <state>/outputs/connect-image.json {image, digest, ...}.
#
# Every download goes into its own new, empty directory and is checked against a pinned
# checksum before it is unpacked. Nothing downloaded is executed here; the JARs only run
# inside the container. Maven Central (repo1.maven.org) is tried first; this Mac's
# network refuses it, so the script falls back to Google's official Maven Central
# mirror. The pinned hashes make the source irrelevant.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../../../../scripts/lib/env.sh
. "$HERE/../../../../scripts/lib/env.sh"

TAG="${1:-kc3.9.2-dbz3.8.0.Final-r1}"
DBZ="3.8.0.Final"
IAM_VER="2.4.1"
IAM_SHA256="c606e28ed8edc215a145fc4146b32dfcca2df8444bcb455cb9c5ee882ab1809a"
MIRRORS=(https://repo1.maven.org/maven2 https://maven-central-asia.storage-download.googleapis.com/maven2)

log() { printf '[connect-image] %s\n' "$*" >&2; }

# Pinned SHA-1s, copied from Maven Central's .sha1 files on 2026-12-23
# (macOS bash 3.2 has no associative arrays, hence the case).
pinned_sha1() {
  case "$1" in
    "debezium-connector-sqlserver-$DBZ-plugin.tar.gz") echo 52e9a8c23700e5661a0433a144bfee0655aba10e ;;
    "debezium-connector-jdbc-$DBZ-plugin.tar.gz") echo b4975f1e34103e7cf56e4ab1166bb96edabc153f ;;
    *) return 1 ;;
  esac
}

# fetch_maven GROUP_PATH ARTIFACT VERSION FILE DEST_DIR
fetch_maven() {
  local gp="$1" art="$2" ver="$3" file="$4" dest="$5" m
  for m in "${MIRRORS[@]}"; do
    if curl -fsS --max-time 300 -o "$dest/$file" "$m/$gp/$art/$ver/$file" 2>/dev/null; then
      log "downloaded $file from ${m%%/maven2}"
      return 0
    fi
  done
  log "could not download $file from any mirror"
  return 1
}

check() { # FILE ALGO WANT
  local got
  got="$(shasum -a "$2" "$1" | awk '{print $1}')"
  [ "$got" = "$3" ] || { log "SHA-$2 mismatch for $(basename "$1"): got $got want $3"; return 1; }
  log "sha$2 ok $(basename "$1")"
}

REPO="${ECR_REPO:-$(terraform -chdir="$HERE/.." output -raw ecr_repository_url)}"
REGISTRY="${REPO%%/*}"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
CTX="$WORK/context"
mkdir -p "$CTX/plugins" "$CTX/libs"

for a in sqlserver jdbc; do
  d="$WORK/dl-$a"; mkdir "$d"
  f="debezium-connector-$a-$DBZ-plugin.tar.gz"
  fetch_maven io/debezium "debezium-connector-$a" "$DBZ" "$f" "$d"
  check "$d/$f" 1 "$(pinned_sha1 "$f")"
  tar -xzf "$d/$f" -C "$CTX/plugins"
done
# The JDBC sink archive bundles the PostgreSQL driver; fail if a future version drops it.
[ -n "$(find "$CTX/plugins/debezium-connector-jdbc" -name 'postgresql-*.jar')" ] \
  || { log "JDBC sink archive has no PostgreSQL driver"; exit 1; }

d="$WORK/dl-iam"; mkdir "$d"
f="aws-msk-iam-auth-$IAM_VER-all.jar"
curl -fsSL --max-time 300 -o "$d/$f" "https://github.com/aws/aws-msk-iam-auth/releases/download/v$IAM_VER/$f"
check "$d/$f" 256 "$IAM_SHA256"
cp "$d/$f" "$CTX/libs/"

cp "$HERE/Dockerfile" "$HERE/entrypoint.sh" "$CTX/"
log "plugins: $(find "$CTX/plugins" -mindepth 1 -maxdepth 1 -type d -exec basename {} \; | sort | tr '\n' ' ')"

IMAGE="$REPO:$TAG"
docker build --platform linux/arm64 --pull -t "$IMAGE" "$CTX"
aws ecr get-login-password --profile "$AWS_PROFILE_BENCH" --region "$AWS_REGION_BENCH" \
  | docker login --username AWS --password-stdin "$REGISTRY" >/dev/null
docker push -q "$IMAGE" >/dev/null
DIGEST="$(aws ecr describe-images --profile "$AWS_PROFILE_BENCH" --region "$AWS_REGION_BENCH" \
  --repository-name "${REPO#*/}" --image-ids imageTag="$TAG" --query 'imageDetails[0].imageDigest' --output text)"
mkdir -p "$SQLLB_STATE_DIR/outputs"
jq -n --arg i "$IMAGE" --arg d "$DIGEST" --arg ts "$(date -u +%FT%TZ)" --arg dbz "$DBZ" --arg iam "$IAM_VER" '{
  image: $i, digest: $d, built_utc: $ts, platform: "linux/arm64",
  kafka_connect: "3.9.2 (apache/kafka:3.9.2, Java 21)", debezium: $dbz, aws_msk_iam_auth: $iam,
  plugins: ["debezium-connector-sqlserver", "debezium-connector-jdbc (bundles postgresql-42.7.15)"]}' \
  >"$SQLLB_STATE_DIR/outputs/connect-image.json"
log "pushed $IMAGE ($DIGEST); set connect_image_tag=$TAG and connect_image_digest=$DIGEST in infra/stacks/capture-msk (variables.tf or -var)"
