#!/bin/sh
set -eu

case "${1:-}" in
    build|test)
        dbt run --select elementary
        ;;
esac

dbt "$@"

case "${1:-}" in
    build|run|compile|test|docs)
        python /app/upload_dbt_artifacts.py
        ;;
esac
