#!/usr/bin/env bash
# Build the SPA and publish it to your stack's S3 bucket, then refresh CloudFront.
# Usage, from the repo root, with your student IAM user's credentials active:
#   infra/deploy-site.sh [app-name]     (default: air-quality; run infra/deploy.sh first)
set -euo pipefail
cd "$(dirname "$0")/.."
source infra/common.sh "$@"

BUCKET=$(stack_output "$STACK" SiteBucketName)
DIST=$(stack_output "$STACK" DistributionId)

(cd client && npm ci && npm run build)

# Hashed assets never change; the HTML pages (/, /privacy.html) must always be revalidated.
aws s3 sync client/dist "s3://$BUCKET" --delete --exclude '*.html' \
  --cache-control "public, max-age=31536000, immutable"
aws s3 sync client/dist "s3://$BUCKET" --exclude '*' --include '*.html' \
  --cache-control "no-cache"
aws cloudfront create-invalidation --distribution-id "$DIST" --paths '/*' >/dev/null

echo "Deployed: $(stack_output "$STACK" SiteUrl)"