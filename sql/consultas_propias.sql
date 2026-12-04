-- Q1. Distribucion de estados de lectura

SELECT estado,
       COUNT(*) AS eventos,
       ROUND(100.0 * COUNT(*) /
           SUM(COUNT(*)) OVER (), 2) AS porcentaje
FROM estrella.fact_lectura
GROUP BY estado
ORDER BY eventos DESC;
-- Q2. Evolucion anual de la actividad lectora

WITH anual AS (
    SELECT d.anio,
           COUNT(*) AS eventos
    FROM estrella.fact_lectura l
    JOIN estrella.dim_fecha d USING (fecha)
    GROUP BY d.anio
)
SELECT anio,
       eventos,
       LAG(eventos) OVER (ORDER BY anio) AS anterior,
       ROUND(
           100.0 * (eventos -
           LAG(eventos) OVER (ORDER BY anio)) /
           NULLIF(LAG(eventos) OVER (ORDER BY anio), 0),
           2
       ) AS variacion_pct
FROM anual
ORDER BY anio;
-- Q3. Obras con mayor interes lector

SELECT o.titulo,
       COUNT(*) AS eventos
FROM estrella.fact_lectura l
JOIN estrella.dim_obra o USING (obra_sk)
WHERE l.estado = 'Want to Read'
GROUP BY o.obra_sk, o.titulo
ORDER BY eventos DESC, o.obra_sk
LIMIT 10;
-- Q4. Ranking anual de obras

WITH ranking AS (
    SELECT d.anio,
           o.titulo,
           COUNT(*) AS eventos,
           DENSE_RANK() OVER (
               PARTITION BY d.anio
               ORDER BY COUNT(*) DESC
           ) AS posicion
    FROM estrella.fact_lectura l
    JOIN estrella.dim_obra o USING (obra_sk)
    JOIN estrella.dim_fecha d USING (fecha)
    GROUP BY d.anio, o.obra_sk, o.titulo
)
SELECT *
FROM ranking
WHERE posicion <= 3
ORDER BY anio, posicion, titulo;
-- Q5. Obras con mas eventos de abandono

SELECT o.titulo,
       COUNT(*) AS abandonos
FROM estrella.fact_lectura l
JOIN estrella.dim_obra o USING (obra_sk)
WHERE l.estado = 'Stopped Reading'
GROUP BY o.obra_sk, o.titulo
ORDER BY abandonos DESC, o.obra_sk
LIMIT 10;
