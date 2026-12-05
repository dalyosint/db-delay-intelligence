-- One-time setup for Databricks Free Edition.
-- Run in the SQL editor (or any SQL warehouse). Safe to re-run.

USE CATALOG workspace;

-- Medallion schemas
CREATE SCHEMA IF NOT EXISTS workspace.db_bronze
  COMMENT 'Raw-ish data: archive stops, live API changes, hourly weather (PySpark)';

CREATE SCHEMA IF NOT EXISTS workspace.db_silver
  COMMENT 'Typed, deduped staging tables and dimensions (dbt)';

CREATE SCHEMA IF NOT EXISTS workspace.db_gold
  COMMENT 'Facts and marts the agent and app read (dbt)';

-- Landing zone for files uploaded from the laptop
-- (Free Edition only reaches a few trusted domains, so downloads happen locally).
CREATE VOLUME IF NOT EXISTS workspace.db_bronze.raw
  COMMENT 'Raw files from the laptop: archive/, weather/, live/';

-- Check
SHOW SCHEMAS IN workspace LIKE 'db_*';
SHOW VOLUMES IN workspace.db_bronze;
