#!/usr/bin/env bash
set -euo pipefail

if [[ ! -w /opt/airflow/data ]]; then
  echo "Direktori data Airflow tidak dapat ditulis." >&2
  exit 1
fi

airflow db migrate

if ! airflow users list --output json |
  python -c 'import json, os, sys; users = json.load(sys.stdin); sys.exit(0 if any(user.get("username") == os.environ["AIRFLOW_ADMIN_USERNAME"] for user in users) else 1)'
then
  airflow users create \
    --username "$AIRFLOW_ADMIN_USERNAME" \
    --password "$AIRFLOW_ADMIN_PASSWORD" \
    --firstname Fleet \
    --lastname Admin \
    --role Admin \
    --email "$AIRFLOW_ADMIN_EMAIL"
fi

exec airflow standalone
