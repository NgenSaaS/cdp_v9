#!/usr/bin/env bash
# Provision, watch or remove the benchmark machine. Credentials are read from ./.env (never committed).
#   ./run.sh plan        show what would be created and the cost check
#   ./run.sh apply       create it (asks you to type yes); the run starts by itself
#   ./run.sh results     download what the instance has uploaded so far
#   ./run.sh destroy     remove everything (the instance removes itself when it finishes anyway)
set -euo pipefail
cd "$(dirname "$0")"
[ -f .env ] || { echo "copy .env.example to .env and fill it in first" >&2; exit 2; }
set -a; . ./.env; set +a
command -v terraform >/dev/null || { echo "install Terraform (>= 1.6) first" >&2; exit 2; }
terraform init -input=false >/dev/null
case "${1:-}" in
  plan) terraform plan ;;
  apply) terraform apply ;;
  results) aws s3 sync "s3://$(terraform output -raw results_bucket)/" ./bench-results && echo "in ./bench-results" ;;
  destroy) terraform destroy ;;
  *) sed -n '2,7p' "$0"; exit 2 ;;
esac
