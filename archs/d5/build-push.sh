#!/usr/bin/env bash
# Build the D5 Debezium Server image (linux/amd64) and push it to this stack's ECR repo.
#
#   archs/d5/build-push.sh [TAG]     # default tag 3.8.0.Final-d5
#
# The task definition pins the image BY DIGEST (docs/02 §9), so a new build only takes effect after
#   (cd infra/stacks/arch-d5 && terraform apply -var image_digest=<digest printed below>)
# (or updating the image_digest default), then `archs/d5/control.sh redeploy` if the task is running.
# The image downloads nothing at start: config is baked in, secrets come from the ECS task env.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../../scripts/lib/env.sh
. "$HERE/../../scripts/lib/env.sh"
# shellcheck source=lib.sh
. "$HERE/lib.sh"
D5_CMD="build-push"

TAG="${1:-3.8.0.Final-d5}"
REPO="$(aws ecr describe-repositories "${AWS_ARGS[@]}" --repository-names "${ECS_CLUSTER}-debezium-server" \
  --query 'repositories[0].repositoryUri' --output text)"
REGISTRY="${REPO%%/*}"

aws ecr get-login-password "${AWS_ARGS[@]}" | docker login --username AWS --password-stdin "$REGISTRY" >/dev/null
d5_log "building $REPO:$TAG"
docker buildx build --platform linux/amd64 --provenance=false --pull \
  -t "$REPO:$TAG" -t "$REPO:$TAG-$(git -C "$HERE" rev-parse --short HEAD)" --push "$HERE/image"
digest="$(aws ecr describe-images "${AWS_ARGS[@]}" --repository-name "${ECS_CLUSTER}-debezium-server" \
  --image-ids imageTag="$TAG" --query 'imageDetails[0].imageDigest' --output text)"
printf '{"image":"%s:%s","digest":"%s","pinned":"%s@%s"}\n' "$REPO" "$TAG" "$digest" "$REPO" "$digest"
