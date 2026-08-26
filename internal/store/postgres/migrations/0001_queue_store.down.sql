BEGIN;

DROP TABLE hecaton.dead_letters;
DROP TABLE hecaton.events;
DROP TABLE hecaton.attempts;
DROP TABLE hecaton.queue_entries;
DROP TABLE hecaton.queue_counters;
DROP TABLE hecaton.jobs;
DROP TABLE hecaton.schema_migrations;
DROP SCHEMA hecaton;

COMMIT;
