#!/bin/sh
set -eu

dbt "$@"

case "${1:-}" in
    build|run|compile|test|docs)
        python /app/upload_dbt_artifacts.py
        ;;
esac
