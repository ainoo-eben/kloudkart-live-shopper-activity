-- Schema for everything the shopper-activity pipeline writes.
-- Idempotent: safe to run on every pipeline start.

CREATE SCHEMA IF NOT EXISTS activity;

COMMENT ON SCHEMA activity IS
    'Live shopper activity: events, quarantined rows, category scoreboard and per-file ingestion log.';
