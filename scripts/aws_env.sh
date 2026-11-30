# Source before AWS commands: source scripts/aws_env.sh
export PATH="$HOME/.local/bin:$PATH"
export AWS_PROFILE="${AWS_PROFILE:-sidequest}"
export AWS_REGION="${AWS_REGION:-ap-southeast-2}"