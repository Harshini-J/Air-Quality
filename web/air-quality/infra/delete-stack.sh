#!/usr/bin/env bash
# Delete your app stack and everything it built.
# Usage, from the repo root, with your IAM user's credentials active:
#   infra/delete-stack.sh [app-name]          (default: air-quality)
# CloudFormation can't delete a bucket that still has files in it, so this empties your site
# bucket first. Deleting a VPC Lambda can take 10-20 minutes while AWS releases its network interface.
set -euo pipefail
cd "$(dirname "$0")/.."
source infra/common.sh "$@"

BUCKET=$(stack_output "$STACK" SiteBucketName)
read -r -p "Delete stack $STACK${BUCKET:+ and empty bucket $BUCKET}? [y/N] " answer
[[ $answer =~ ^[Yy]$ ]] || { echo "Nothing deleted."; exit 0; }

if [ -n "$BUCKET" ]; then
  aws s3 rm "s3://$BUCKET" --recursive
fi
aws cloudformation delete-stack --stack-name "$STACK"
echo "Deleting $STACK (this can take 10-20 minutes)..."
aws cloudformation wait stack-delete-complete --stack-name "$STACK"
echo "Deleted $STACK."