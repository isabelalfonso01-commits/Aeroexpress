-- =====================================================================================
-- AeroExpress · consultas sobre el modelo operativo (PostgreSQL / Neon)
-- "Último mes" = noviembre de 2026, el mes simulado. En producción, el rango sería
--   [date_trunc('month', now()) - interval '1 month', date_trunc('month', now())).
-- =====================================================================================

-- -------------------------------------------------------------------------------------
-- Consulta 1 · P1 (detalle): pedidos entregados en noviembre con más de 10 minutos de
-- retraso sobre la hora prometida, con el peso que tiene ese retraso en su tipo de envío.
-- INNER JOIN de cinco tablas + CTE + agregación (COUNT ... GROUP BY) + ventana (RANK).
-- -------------------------------------------------------------------------------------
WITH periodo AS (
    SELECT TIMESTAMP '2026-11-01' AS ini, TIMESTAMP '2026-12-01' AS fin
),
entregados_mes AS (                       -- denominador: entregados del mes por tipo de envío
    SELECT p.tipo_servicio_id, COUNT(*) AS entregados
    FROM pedido p
    JOIN entrega e ON e.pedido_id = p.pedido_id
    CROSS JOIN periodo
    WHERE p.estado = 'entregado'
      AND e.hora_entrega >= periodo.ini AND e.hora_entrega < periodo.fin
    GROUP BY p.tipo_servicio_id
),
retrasos AS (
    SELECT p.pedido_id, c.nombre AS cliente, tc.nombre AS tipo_cliente,
           ts.tipo_servicio_id, ts.nombre AS tipo_servicio, e.dron_id,
           p.hora_prometida, e.hora_entrega,
           ROUND(EXTRACT(EPOCH FROM (e.hora_entrega - p.hora_prometida)) / 60, 1) AS retraso_min
    FROM pedido p
    JOIN entrega e        ON e.pedido_id = p.pedido_id
    JOIN direccion d      ON d.direccion_id = p.direccion_id
    JOIN cliente c        ON c.cliente_id = d.cliente_id
    JOIN tipo_cliente tc  ON tc.tipo_cliente_id = c.tipo_cliente_id
    JOIN tipo_servicio ts ON ts.tipo_servicio_id = p.tipo_servicio_id
    CROSS JOIN periodo
    WHERE p.estado = 'entregado'
      AND e.hora_entrega >= periodo.ini AND e.hora_entrega < periodo.fin
      AND e.hora_entrega > p.hora_prometida + INTERVAL '10 minutes'
)
SELECT r.pedido_id, r.cliente, r.tipo_cliente, r.tipo_servicio, r.dron_id,
       r.hora_prometida, r.hora_entrega, r.retraso_min,
       RANK() OVER (PARTITION BY r.tipo_servicio ORDER BY r.retraso_min DESC) AS puesto_en_su_servicio,
       ROUND(100.0 * COUNT(*) OVER (PARTITION BY r.tipo_servicio) / em.entregados, 2) AS pct_retrasados_servicio
FROM retrasos r
JOIN entregados_mes em ON em.tipo_servicio_id = r.tipo_servicio_id
ORDER BY r.retraso_min DESC;

-- -------------------------------------------------------------------------------------
-- Consulta 2 · P2 (resumen): entregas e ingresos cobrados por dron en noviembre, con su
-- puesto dentro de la base y su cuota de los ingresos de la base.
-- LEFT JOIN (para que salgan también los drones sin entregas) + GROUP BY + ventanas.
-- -------------------------------------------------------------------------------------
WITH por_dron AS (
    SELECT d.dron_id, b.nombre AS base, m.nombre AS modelo, d.estado,
           COUNT(e.entrega_id) FILTER (WHERE p.estado = 'entregado')              AS entregas,
           COALESCE(SUM(pg.importe) FILTER (WHERE pg.estado = 'cobrado'), 0)      AS ingresos_eur
    FROM dron d
    JOIN base b             ON b.base_id = d.base_id
    JOIN modelo_dron m      ON m.modelo_id = d.modelo_id
    LEFT JOIN entrega e     ON e.dron_id = d.dron_id
                           AND e.hora_despegue >= TIMESTAMP '2026-11-01'
                           AND e.hora_despegue <  TIMESTAMP '2026-12-01'
    LEFT JOIN pedido p      ON p.pedido_id = e.pedido_id
    LEFT JOIN pago pg       ON pg.pedido_id = p.pedido_id
    GROUP BY d.dron_id, b.nombre, m.nombre, d.estado
)
SELECT dron_id, base, modelo, estado, entregas, ingresos_eur,
       RANK() OVER (PARTITION BY base ORDER BY ingresos_eur DESC)                          AS puesto_en_base,
       ROUND(100.0 * ingresos_eur / NULLIF(SUM(ingresos_eur) OVER (PARTITION BY base), 0), 1) AS pct_ingresos_base
FROM por_dron
ORDER BY base, puesto_en_base;
