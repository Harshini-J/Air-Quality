#!/usr/bin/env bash
# Deploy (or update) your app stack with plain CloudFormation.
# Usage, from the repo root, with your student IAM user's credentials active:
#   infra/deploy.sh [app-name]          (default: air-quality)
# The stack is named <your-user-name>-<app-name>. Shared settings (subnets, security group,
# HBase REST URL, ...) come from the instructor's class-setup stack, so there is nothing to pass.
# To use a different HBase REST server, set HBASE_REST_URL, e.g.
#   HBASE_REST_URL=http://<primary-node-private-dns>:8070 infra/deploy.sh air-quality
set -euo pipefail
cd "$(dirname "$0")/.."
source infra/common.sh "$@"

DEPLOYER_ROLE=$(class_output DeployerRoleArn)
ARTIFACT_BUCKET=$(class_output ArtifactBucket)
PARAMS=(
  "SubnetIds=$(class_output SubnetIds)"
  "LambdaSecurityGroupId=$(class_output LambdaSecurityGroupId)"
  "HBaseRestUrl=${HBASE_REST_URL:-$(class_output HBaseRestUrl)}"
  "PermissionsBoundaryArn=$(class_output PermissionsBoundaryArn)"
  "WebAclArn=$(class_output WebAclArn)"
)
# The CloudFront-to-API secret is generated once, on first deploy; later deploys keep it.
if ! aws cloudformation describe-stacks --stack-name "$STACK" >/dev/null 2>&1; then
  PARAMS+=("OriginVerifySecret=$(node -e "console.log(require('node:crypto').randomBytes(32).toString('hex'))")")
fi
echo "Deploying stack $STACK as $USER_NAME"

# 1. Stage only what the Lambda needs: the code, plus any runtime npm dependencies,
#    installed exactly as locked, without dev tools like Express.
rm -rf build/lambda
mkdir -p build/lambda/core build/lambda/lambda
cp api/package.json api/package-lock.json build/lambda/
cp api/core/*.js build/lambda/core/
find api/lambda -maxdepth 1 -name '*.js' ! -name '*.test.js' -exec cp {} build/lambda/lambda/ \;
(cd build/lambda && npm ci --omit=dev --no-audit --no-fund)

# 2. Zip and upload the code to your folder of the class bucket, and write a copy of the
#    template that points at it.
aws cloudformation package \
  --template-file infra/template.yaml \
  --s3-bucket "$ARTIFACT_BUCKET" \
  --s3-prefix "$USER_NAME" \
  --output-template-file build/packaged.yaml

# 3. Create or update the stack through a change set. --role-arn makes CloudFormation build it
#    as the class deployer role (you can't create these resources directly), and
#    CAPABILITY_IAM acknowledges that the stack creates an IAM role.
aws cloudformation deploy \
  --template-file build/packaged.yaml \
  --stack-name "$STACK" \
  --role-arn "$DEPLOYER_ROLE" \
  --capabilities CAPABILITY_IAM \
  --tags "owner=$USER_NAME" \
  --no-fail-on-empty-changeset \
  --parameter-overrides "${PARAMS[@]}"

aws cloudformation describe-stacks --stack-name "$STACK" --query 'Stacks[0].Outputs' --output table