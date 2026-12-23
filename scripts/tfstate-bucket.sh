#!/usr/bin/env bash
# Create (or re-assert the settings of) the Terraform state bucket for all
# sqllb-bench stacks (docs/02 §1): versioned, SSE-S3 with bucket key, all public
# access blocked, TLS-only bucket policy, contract tags. Idempotent.
#   scripts/tfstate-bucket.sh
set -euo pipefail
# shellcheck source=lib/env.sh
. "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib/env.sh"

BUCKET="${TFSTATE_BUCKET:-sqllb-bench-tfstate-332745928618}"
A=(--profile "$AWS_PROFILE_BENCH" --region "$AWS_REGION_BENCH")

if aws s3api head-bucket "${A[@]}" --bucket "$BUCKET" >/dev/null 2>&1; then
  echo "bucket $BUCKET exists"
else
  aws s3api create-bucket "${A[@]}" --bucket "$BUCKET" \
    --create-bucket-configuration "LocationConstraint=$AWS_REGION_BENCH" >/dev/null
  echo "created bucket $BUCKET"
fi

# Tag first: the sandbox account's Cloud Custodian marks untagged buckets for
# deletion (it keys on "Owner"), so get the tags on before anything else.
aws s3api put-bucket-tagging "${A[@]}" --bucket "$BUCKET" --tagging 'TagSet=[
  {Key=project,Value=sqllb-bench},{Key=owner,Value=alex.feng@databricks.com},
  {Key=Owner,Value=alex.feng@databricks.com},{Key=architecture,Value=shared},
  {Key=managed_by,Value=script},{Key=Name,Value=sqllb-bench-tfstate}]'
aws s3api put-public-access-block "${A[@]}" --bucket "$BUCKET" --public-access-block-configuration \
  BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
aws s3api put-bucket-ownership-controls "${A[@]}" --bucket "$BUCKET" \
  --ownership-controls 'Rules=[{ObjectOwnership=BucketOwnerEnforced}]'
aws s3api put-bucket-versioning "${A[@]}" --bucket "$BUCKET" --versioning-configuration Status=Enabled
aws s3api put-bucket-encryption "${A[@]}" --bucket "$BUCKET" --server-side-encryption-configuration \
  '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"},"BucketKeyEnabled":true}]}'
aws s3api put-bucket-policy "${A[@]}" --bucket "$BUCKET" --policy "$(jq -nc --arg b "$BUCKET" '{
  Version: "2012-10-17",
  Statement: [{Sid: "DenyInsecureTransport", Effect: "Deny", Principal: "*", Action: "s3:*",
    Resource: ["arn:aws:s3:::\($b)", "arn:aws:s3:::\($b)/*"],
    Condition: {Bool: {"aws:SecureTransport": "false"}}}]}')"

echo "versioning: $(aws s3api get-bucket-versioning "${A[@]}" --bucket "$BUCKET" --query Status --output text)"
echo "encryption: $(aws s3api get-bucket-encryption "${A[@]}" --bucket "$BUCKET" \
  --query 'ServerSideEncryptionConfiguration.Rules[0].ApplyServerSideEncryptionByDefault.SSEAlgorithm' --output text)"
echo "tags: $(aws s3api get-bucket-tagging "${A[@]}" --bucket "$BUCKET" --query 'TagSet[].Key' --output text)"
