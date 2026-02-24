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

# Table for persistent storage of bad records for auditability
CREATE TABLE IF NOT EXISTS bad_heartbeats (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  raw_payload JSONB NOT NULL,
  error_reason TEXT NOT NULL,
  source_topic TEXT,
  partition INT,
  offset BIGINT,
  correlation_id UUID NULL,
  failed_at TIMESTAMPTZ DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_bad_heartbeats_failed_at ON bad_heartbeats (failed_at);
CREATE INDEX IF NOT EXISTS idx_bad_heartbeats_correlation_id ON bad_heartbeats (correlation_id);
SQL

echo "Database initialization completed"
