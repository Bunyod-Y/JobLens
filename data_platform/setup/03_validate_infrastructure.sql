-- 03_validate_infrastructure.sql
-- Read-only infrastructure validation. No writes. Run after 01 and 02.

-- INF-01: joblens catalog exists (expect joblens in the result)
SHOW CATALOGS;

-- INF-02 / INF-03: all six project schemas exist with the expected comments
SELECT schema_name, comment
FROM joblens.information_schema.schemata
WHERE schema_name IN ('bronze', 'silver', 'gold', 'metadata', 'quarantine', 'test')
ORDER BY schema_name;

-- INF-05: no business or metadata tables created prematurely (expect zero rows)
SELECT table_schema, table_name
FROM joblens.information_schema.tables
WHERE table_schema NOT IN ('information_schema')
ORDER BY table_schema, table_name;
