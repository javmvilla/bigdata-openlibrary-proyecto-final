ANALYZE estrella.fact_lectura;
ANALYZE estrella.dim_obra;

BEGIN;

\echo === SIN INDICE ===

DROP INDEX estrella.idx_lectura_estado;

\ir planes_lectura.sql

\echo === CON INDICE ===

CREATE INDEX idx_lectura_estado
ON estrella.fact_lectura (estado);

\ir planes_lectura.sql

ROLLBACK;
