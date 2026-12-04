-- Q3
EXPLAIN (ANALYZE, BUFFERS)
SELECT o.titulo, COUNT(*) AS eventos
FROM estrella.fact_lectura l
JOIN estrella.dim_obra o USING (obra_sk)
WHERE l.estado = 'Want to Read'
GROUP BY o.obra_sk, o.titulo
ORDER BY eventos DESC, o.obra_sk
LIMIT 10;

-- Q5
EXPLAIN (ANALYZE, BUFFERS)
SELECT o.titulo, COUNT(*) AS abandonos
FROM estrella.fact_lectura l
JOIN estrella.dim_obra o USING (obra_sk)
WHERE l.estado = 'Stopped Reading'
GROUP BY o.obra_sk, o.titulo
ORDER BY abandonos DESC, o.obra_sk
LIMIT 10;
