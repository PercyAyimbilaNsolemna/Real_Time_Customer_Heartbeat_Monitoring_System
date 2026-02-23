#!/usr/bin/env bash
set -euo pipefail

# This script runs inside the official Postgres container at initialization.
# It uses environment variables provided by the container (`POSTGRES_USER`,
# `POSTGRES_PASSWORD`, `POSTGRES_DB`) to create the database schema and indexes
# required by the application.

echo "Running database initialization script"

psql_args=("--username" "${POSTGRES_USER}" "--dbname" "${POSTGRES_DB}")

# Create extensions and tables
psql "${psql_args[@]}" <<'SQL'
CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS heartbeats (
  id UUID PRIMARY KEY,
  customer_id UUID NOT NULL,
  heart_rate INTEGER NOT NULL,
  recorded_at TIMESTAMPTZ NOT NULL,
  created_at TIMESTAMPTZ DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_heartbeats_recorded_at ON heartbeats (recorded_at);
CREATE INDEX IF NOT EXISTS idx_heartbeats_customer_id ON heartbeats (customer_id);
SQL

echo "Database initialization completed"
