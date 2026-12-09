-- workflow-world-pgboss divergence: neutralized. Upstream copies pending pg-boss
-- jobs then runs DROP SCHEMA pgboss CASCADE, which would destroy any pg-boss
-- schema named "pgboss" in the database.
SELECT 1;
