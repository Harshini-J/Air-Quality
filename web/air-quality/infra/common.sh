# Shared by deploy.sh and deploy-site.sh (sourced, not run).
# Works out who is deploying, which stack is theirs, and reads the class-wide settings.

CLASS_STACK=${CLASS_STACK:-webapp-class}

# IAM user name of whoever's credentials are active, e.g. student-jdoe.
CALLER_ARN=$(aws sts get-caller-identity --query Arn --output text)
case "$CALLER_ARN" in
  *:user/*) USER_NAME=${CALLER_ARN##*/} ;;
  *)
    echo "Run this as your student IAM user (current identity: $CALLER_ARN)." >&2
    exit 1
    ;;
esac

# Every student's stacks, and so their resources, are named <user-name>-<app>.
APP=${1:-air-quality}
STACK="$USER_NAME-$APP"

stack_output() { # stack_output <stack> <output-key>; prints "" if the output doesn't exist
  local value
  value=$(aws cloudformation describe-stacks --stack-name "$1" \
    --query "Stacks[0].Outputs[?OutputKey=='$2'].OutputValue | [0]" --output text)
  [ "$value" = None ] && value=
  printf '%s' "$value"
}
class_output() { stack_output "$CLASS_STACK" "$1"; }