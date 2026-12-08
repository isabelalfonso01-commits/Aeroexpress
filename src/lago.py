"""
Construcción del lago de AeroExpress con DuckDB: bronze -> silver -> gold.

  bronze  copia inmutable de lo que llega, tal cual, particionada por fecha de ingesta
          (CSV de PostgreSQL, JSON Lines de telemetría y de vuelos). Esquema en lectura.
  silver  Parquet tipado y limpio. Aquí se aplica el esquema y las reglas de calidad;
          lo que no las cumple va a silver/cuarentena con el motivo.
  gold    una tabla Parquet por pregunta de negocio, lista para consultar.

El catálogo es un fichero DuckDB (lago/catalogo.duckdb) con una vista por tabla.
"""
import json
import shutil
import time
from pathlib import Path

import duckdb

AHORA = "2026-11-30 20:45:00"
MES_INI, MES_FIN = "2026-11-01", "2026-12-01"
FECHA_INGESTA = "2026-12-01"
BBOX = (42.10, 42.36, -8.90, -8.55)
UMBRAL_RETRASO_MIN = 10
CORREDOR_M = 50
BATERIA_MIN_DISPONIBLE = 60
MARGEN_ALCANCE = 1.2
LATIDO_MAX_MIN = 15


def tamano(ruta: Path) -> int:
    return sum(f.stat().st_size for f in ruta.rglob("*") if f.is_file())


def mb(n):
    return f"{n / 1_048_576:,.1f} MB"


class Lago:
    def __init__(self, fuentes: Path, lago: Path):
        self.fuentes, self.lago = fuentes, lago
        self.bronze, self.silver, self.gold = lago / "bronze", lago / "silver", lago / "gold"
        self.con = duckdb.connect()
        self.medidas = {}

    def q(self, sql):
        return self.con.execute(sql)

    def n(self, ruta):
        return self.q(f"SELECT count(*) FROM read_parquet('{ruta}', hive_partitioning=true)").fetchall()[0][0]

    # ------------------------------------------------------------------ bronze
    def ingesta_bronze(self):
        print("\n[1/3] BRONZE · ingesta sin transformar")
        destinos = {"operativo": "*.csv", "telemetria": "*.jsonl", "vuelos": "*.jsonl"}
        for fuente, patron in destinos.items():
            origen = self.fuentes / fuente
            for f in sorted(origen.glob(patron)):
                if fuente == "operativo":
                    dest = self.bronze / fuente / f.stem / f"fecha_ingesta={FECHA_INGESTA}" / f.name
                else:   # telemetría y vuelos llegan un fichero por día
                    dia = f.stem.split("_")[-1]
                    dest = self.bronze / fuente / f"fecha={dia}" / f.name
                dest.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(f, dest)
        for fuente in destinos:
            ficheros = [f for f in (self.bronze / fuente).rglob("*") if f.is_file()]
            filas = sum(sum(1 for _ in open(f, encoding="utf-8")) - (1 if f.suffix == ".csv" else 0) for f in ficheros)
            print(f"  bronze/{fuente:<11} {len(ficheros):>3} ficheros  {filas:>9,} filas  {mb(tamano(self.bronze / fuente)):>10}")
            self.medidas[f"bronze_{fuente}_bytes"] = tamano(self.bronze / fuente)
        manifiesto = {"fecha_ingesta": FECHA_INGESTA, "ficheros": [str(f.relative_to(self.bronze)) for f in self.bronze.rglob("*") if f.is_file()]}
        (self.bronze / "_manifiesto.json").write_text(json.dumps(manifiesto, indent=1), encoding="utf-8")

    # ------------------------------------------------------------------ silver
    def construir_silver(self):
        print("\n[2/3] SILVER · esquema, limpieza y reglas de calidad")
        s, b = self.silver, self.bronze
        (s / "cuarentena").mkdir(parents=True, exist_ok=True)
        op = lambda t: f"read_csv('{b}/operativo/{t}/*/*.csv', all_varchar=true, header=true)"

        # dimensiones: solo tipado (vienen de tablas con restricciones en PostgreSQL)
        dims = {
            "tipo_cliente": "tipo_cliente_id::SMALLINT AS tipo_cliente_id, nombre",
            "cliente": "cliente_id::INTEGER AS cliente_id, tipo_cliente_id::SMALLINT AS tipo_cliente_id, nombre, email, telefono, fecha_alta::DATE AS fecha_alta",
            "direccion": "direccion_id::INTEGER AS direccion_id, cliente_id::INTEGER AS cliente_id, calle, codigo_postal, municipio, lat::DOUBLE AS lat, lon::DOUBLE AS lon",
            "base": "base_id::SMALLINT AS base_id, nombre, municipio, lat::DOUBLE AS lat, lon::DOUBLE AS lon",
            "modelo_dron": "modelo_id::SMALLINT AS modelo_id, nombre, carga_max_kg::DOUBLE AS carga_max_kg, autonomia_km::DOUBLE AS autonomia_km, bateria_wh::INTEGER AS bateria_wh",
            "dron": "dron_id, modelo_id::SMALLINT AS modelo_id, base_id::SMALLINT AS base_id, matricula, fecha_alta::DATE AS fecha_alta, estado",
            "tipo_servicio": "tipo_servicio_id::SMALLINT AS tipo_servicio_id, nombre, plazo_min::INTEGER AS plazo_min, precio_base::DECIMAL(6,2) AS precio_base, precio_km::DECIMAL(6,2) AS precio_km",
            "pago": "pago_id::INTEGER AS pago_id, pedido_id::INTEGER AS pedido_id, metodo, importe::DECIMAL(8,2) AS importe, fecha_pago::TIMESTAMP AS fecha_pago, estado",
        }
        for t, cols in dims.items():
            self.q(f"COPY (SELECT {cols} FROM {op(t)}) TO '{s}/{t}.parquet' (FORMAT parquet)")

        ts = lambda c: (f"coalesce(try_strptime({c}, '%Y-%m-%d %H:%M:%S'), try_strptime({c}, '%d/%m/%Y %H:%M:%S'))")
        # PEDIDO · R1 formato de fecha y estado normalizados · R2 sin duplicados · R3 coherencia
        self.q(f"""
            CREATE TEMP TABLE pedido_t AS
            SELECT pedido_id::INTEGER AS pedido_id, direccion_id::INTEGER AS direccion_id,
                   base_id::SMALLINT AS base_id, tipo_servicio_id::SMALLINT AS tipo_servicio_id, categoria,
                   peso_kg::DOUBLE AS peso_kg, distancia_km::DOUBLE AS distancia_km, importe::DECIMAL(8,2) AS importe,
                   {ts('fecha_solicitud')} AS fecha_solicitud, {ts('hora_prometida')} AS hora_prometida,
                   lower(trim(estado)) AS estado
            FROM {op('pedido')}
            QUALIFY row_number() OVER (PARTITION BY pedido_id ORDER BY fecha_solicitud) = 1""")
        regla_pedido = f"""CASE WHEN fecha_solicitud IS NULL OR hora_prometida IS NULL THEN 'fecha_ilegible'
                                WHEN hora_prometida <= fecha_solicitud THEN 'promesa_anterior_a_solicitud'
                                WHEN estado NOT IN ('pendiente','en_reparto','entregado','cancelado','fallido') THEN 'estado_desconocido'
                                WHEN importe < 0 OR peso_kg <= 0 THEN 'valor_fuera_de_rango' END"""
        self.q(f"COPY (SELECT * FROM pedido_t WHERE ({regla_pedido}) IS NULL) TO '{s}/pedido.parquet' (FORMAT parquet)")
        self.q(f"COPY (SELECT *, {regla_pedido} AS motivo FROM pedido_t WHERE ({regla_pedido}) IS NOT NULL) TO '{s}/cuarentena/pedido.parquet' (FORMAT parquet)")

        # ENTREGA · R2 sin duplicados · R4 integridad con pedido · R3 secuencia temporal
        self.q(f"""
            CREATE TEMP TABLE entrega_t AS
            SELECT DISTINCT entrega_id::INTEGER AS entrega_id, pedido_id::INTEGER AS pedido_id, dron_id,
                   hora_asignacion::TIMESTAMP AS hora_asignacion, hora_despegue::TIMESTAMP AS hora_despegue,
                   nullif(hora_entrega,'')::TIMESTAMP AS hora_entrega, nullif(hora_regreso,'')::TIMESTAMP AS hora_regreso, estado
            FROM {op('entrega')}""")
        regla_entrega = f"""CASE WHEN pedido_id NOT IN (SELECT pedido_id FROM read_parquet('{s}/pedido.parquet')) THEN 'pedido_inexistente'
                                 WHEN hora_entrega < hora_despegue THEN 'entrega_anterior_al_despegue' END"""
        self.q(f"COPY (SELECT * FROM entrega_t WHERE ({regla_entrega}) IS NULL) TO '{s}/entrega.parquet' (FORMAT parquet)")
        self.q(f"COPY (SELECT *, {regla_entrega} AS motivo FROM entrega_t WHERE ({regla_entrega}) IS NOT NULL) TO '{s}/cuarentena/entrega.parquet' (FORMAT parquet)")

        # TELEMETRÍA · R2 sin duplicados (dron, instante) · R5 posición dentro de la zona · R6 batería 0-100
        #   R8 cambio de esquema: el firmware 2.0 llama bat_pct a bateria_pct -> se unifican
        #   R9 eventos tardíos: se particiona por la fecha del evento (ts), no por la de llegada
        t0 = time.perf_counter()
        self.q(f"""
            CREATE TEMP TABLE tele_t AS
            SELECT DISTINCT dron_id, entrega_id::INTEGER AS entrega_id, ts::TIMESTAMP AS ts, lat::DOUBLE AS lat, lon::DOUBLE AS lon,
                   alt_m::SMALLINT AS alt_m, vel_kmh::DOUBLE AS vel_kmh,
                   coalesce(bateria_pct, bat_pct)::DOUBLE AS bateria_pct,
                   viento_kmh::DOUBLE AS viento_kmh, estado, coalesce(firmware, '1.x') AS firmware,
                   CAST(ts::TIMESTAMP AS DATE) AS fecha, fecha::DATE AS fecha_llegada
            FROM read_json('{b}/telemetria/*/*.jsonl', format='newline_delimited', hive_partitioning=true,
                           columns={{dron_id:'VARCHAR', entrega_id:'VARCHAR', ts:'VARCHAR', lat:'VARCHAR', lon:'VARCHAR',
                                    alt_m:'VARCHAR', vel_kmh:'VARCHAR', bateria_pct:'VARCHAR', bat_pct:'VARCHAR',
                                    viento_kmh:'VARCHAR', estado:'VARCHAR', firmware:'VARCHAR'}})""")
        regla_tele = f"""CASE WHEN lat IS NULL OR lon IS NULL THEN 'gps_nulo'
                              WHEN lat NOT BETWEEN {BBOX[0]} AND {BBOX[1]} OR lon NOT BETWEEN {BBOX[2]} AND {BBOX[3]} THEN 'gps_fuera_de_zona'
                              WHEN bateria_pct NOT BETWEEN 0 AND 100 THEN 'bateria_fuera_de_rango' END"""
        self.q(f"COPY (SELECT * FROM tele_t WHERE ({regla_tele}) IS NULL ORDER BY dron_id, ts) TO '{s}/telemetria' (FORMAT parquet, PARTITION_BY (fecha), OVERWRITE_OR_IGNORE)")
        self.q(f"COPY (SELECT *, {regla_tele} AS motivo FROM tele_t WHERE ({regla_tele}) IS NOT NULL) TO '{s}/cuarentena/telemetria.parquet' (FORMAT parquet)")
        self.medidas["silver_telemetria_s"] = time.perf_counter() - t0

        # VUELOS (documentos de MongoDB) · se aplanan en vuelo + incidencia; R7 sin clima -> viento nulo, se conserva
        vj = f"read_json('{b}/vuelos/*/*.jsonl', format='newline_delimited', hive_partitioning=true, union_by_name=true, sample_size=-1)"
        self.q(f"""
            COPY (SELECT entrega_id::INTEGER AS entrega_id, dron_id, base_id::SMALLINT AS base_id,
                         inicio."$date"::TIMESTAMP AS inicio, fin."$date"::TIMESTAMP AS fin, estado,
                         ruta_autorizada.coordinates[1][2]::DOUBLE AS lat_origen, ruta_autorizada.coordinates[1][1]::DOUBLE AS lon_origen,
                         ruta_autorizada.coordinates[2][2]::DOUBLE AS lat_destino, ruta_autorizada.coordinates[2][1]::DOUBLE AS lon_destino,
                         corredor_m::INTEGER AS corredor_m, distancia_km::DOUBLE AS distancia_km,
                         bateria.inicio::DOUBLE AS bateria_inicio, bateria.fin::DOUBLE AS bateria_fin,
                         round(bateria.inicio - bateria.fin, 1) AS bateria_consumida,
                         clima.viento_kmh::DOUBLE AS viento_kmh, len(incidencias) AS n_incidencias
                  FROM {vj}) TO '{s}/vuelo.parquet' (FORMAT parquet)""")
        self.q(f"""
            COPY (SELECT entrega_id::INTEGER AS entrega_id, dron_id, i.tipo AS tipo, i.t."$date"::TIMESTAMP AS ts,
                         i.lat::DOUBLE AS lat, i.lon::DOUBLE AS lon, i.gravedad::SMALLINT AS gravedad, to_json(i) AS detalle
                  FROM (SELECT entrega_id, dron_id, unnest(incidencias) AS i FROM {vj})) TO '{s}/incidencia.parquet' (FORMAT parquet)""")

        for t in ["pedido", "entrega", "pago", "vuelo", "incidencia"]:
            print(f"  silver/{t:<12} {self.n(f'{s}/{t}.parquet'):>9,} filas")
        print(f"  silver/telemetria   {self.n(f'{s}/telemetria/*/*.parquet'):>9,} filas  "
              f"(Parquet {mb(tamano(s / 'telemetria'))} frente a {mb(self.medidas['bronze_telemetria_bytes'])} en JSON Lines)")
        self.medidas["silver_telemetria_bytes"] = tamano(s / "telemetria")
        print("  Cuarentena (filas rechazadas por regla):")
        for t in ["pedido", "entrega", "telemetria"]:
            for motivo, n in self.q(f"SELECT motivo, count(*) FROM read_parquet('{s}/cuarentena/{t}.parquet') GROUP BY 1 ORDER BY 2 DESC").fetchall():
                print(f"    {t:<11} {motivo:<30} {n:>6,}")
        dup = {
            "pedido": self.q(f"SELECT count(*) - count(DISTINCT pedido_id) FROM {op('pedido')}").fetchall()[0][0],
            "entrega": self.q(f"SELECT (SELECT count(*) FROM {op('entrega')}) - (SELECT count(*) FROM entrega_t)").fetchall()[0][0],
            "telemetria": self.q(f"SELECT (SELECT count(*) FROM read_json('{b}/telemetria/*/*.jsonl', format='newline_delimited')) - (SELECT count(*) FROM tele_t)").fetchall()[0][0],
        }
        print("  Duplicados eliminados: " + ", ".join(f"{k}={v:,}" for k, v in dup.items()))
        tardias, v2 = self.q("SELECT count(*) FILTER (WHERE fecha_llegada > fecha), count(*) FILTER (WHERE firmware = '2.0') FROM tele_t").fetchall()[0]
        print(f"  Lecturas tardías reubicadas en la partición de su día: {tardias:,} · lecturas del firmware 2.0 unificadas: {v2:,}")
        b2b = self.q(f"SELECT count(*) FROM {op('pedido')} WHERE fecha_solicitud LIKE '__/__/____%'").fetchall()[0][0]
        print(f"  Fechas en formato dd/mm/aaaa normalizadas: {b2b:,} pedidos")
        sin_clima = self.q(f"SELECT count(*) FROM read_parquet('{s}/vuelo.parquet') WHERE viento_kmh IS NULL").fetchall()[0][0]
        print(f"  Vuelos sin el campo clima (se conservan con viento nulo): {sin_clima:,}")

    # ------------------------------------------------------------------ gold
    def construir_gold(self):
        print("\n[3/3] GOLD · una tabla por pregunta")
        s, g = self.silver, self.gold
        g.mkdir(parents=True, exist_ok=True)
        S = lambda t: f"read_parquet('{s}/{t}.parquet')"
        tele = f"read_parquet('{s}/telemetria/*/*.parquet', hive_partitioning=true)"

        # P1 · detalle de pedidos entregados con más de 10 min de retraso sobre la hora prometida
        self.q(f"""COPY (
            SELECT p.pedido_id, c.nombre AS cliente, tc.nombre AS tipo_cliente, ts.nombre AS tipo_servicio,
                   e.dron_id, p.fecha_solicitud, p.hora_prometida, e.hora_entrega,
                   round(date_diff('second', p.hora_prometida, e.hora_entrega) / 60.0, 1) AS retraso_min
            FROM {S('pedido')} p
            JOIN {S('entrega')} e USING (pedido_id)
            JOIN {S('direccion')} d USING (direccion_id)
            JOIN {S('cliente')} c ON c.cliente_id = d.cliente_id
            JOIN {S('tipo_cliente')} tc ON tc.tipo_cliente_id = c.tipo_cliente_id
            JOIN {S('tipo_servicio')} ts USING (tipo_servicio_id)
            WHERE p.estado = 'entregado' AND e.hora_entrega >= '{MES_INI}' AND e.hora_entrega < '{MES_FIN}'
              AND date_diff('second', p.hora_prometida, e.hora_entrega) > {UMBRAL_RETRASO_MIN * 60}
            ORDER BY retraso_min DESC) TO '{g}/p1_retrasos.parquet' (FORMAT parquet)""")

        # P2 · entregas e ingresos por dron en el mes
        self.q(f"""COPY (
            SELECT d.dron_id, b.nombre AS base, m.nombre AS modelo,
                   count(e.entrega_id) FILTER (WHERE p.estado = 'entregado') AS entregas,
                   coalesce(sum(pg.importe) FILTER (WHERE pg.estado = 'cobrado'), 0) AS ingresos_eur,
                   rank() OVER (ORDER BY coalesce(sum(pg.importe) FILTER (WHERE pg.estado = 'cobrado'), 0) DESC) AS puesto
            FROM {S('dron')} d
            JOIN {S('base')} b USING (base_id)
            JOIN {S('modelo_dron')} m USING (modelo_id)
            LEFT JOIN {S('entrega')} e ON e.dron_id = d.dron_id AND e.hora_despegue >= '{MES_INI}' AND e.hora_despegue < '{MES_FIN}'
            LEFT JOIN {S('pedido')} p ON p.pedido_id = e.pedido_id
            LEFT JOIN {S('pago')} pg ON pg.pedido_id = p.pedido_id
            GROUP BY ALL ORDER BY ingresos_eur DESC) TO '{g}/p2_dron_mes.parquet' (FORMAT parquet)""")

        # P3 · tramos (celdas de unos 500 m) con más incidencias y más lecturas fuera del corredor autorizado
        t0 = time.perf_counter()
        self.q(f"""COPY (
            WITH lect AS (
                SELECT t.lat, t.lon, v.lat_origen AS la, v.lon_origen AS loa, v.lat_destino AS lb, v.lon_destino AS lob
                FROM {tele} t JOIN {S('vuelo')} v USING (entrega_id)
                WHERE t.estado IN ('en_ruta','regreso') AND t.ts >= '{MES_INI}' AND t.ts < '{MES_FIN}'),
            geo AS (
                SELECT lat, lon,
                       (lon - loa) * cos(radians(la)) * 111320 AS px, (lat - la) * 110540 AS py,
                       (lob - loa) * cos(radians(la)) * 111320 AS vx, (lb - la) * 110540 AS vy
                FROM lect),
            desvio AS (
                SELECT lat, lon,
                       greatest(0, least(1, (px*vx + py*vy) / nullif(vx*vx + vy*vy, 0))) AS k, px, py, vx, vy FROM geo),
            celdas_t AS (
                SELECT floor(lat / 0.0045)::INT AS ci, floor(lon / 0.006)::INT AS cj,
                       count(*) AS lecturas,
                       avg(sqrt(pow(px - k*vx, 2) + pow(py - k*vy, 2))) AS desvio_medio_m,
                       avg((sqrt(pow(px - k*vx, 2) + pow(py - k*vy, 2)) > {CORREDOR_M})::INT) AS frac_fuera
                FROM desvio GROUP BY 1, 2),
            celdas_i AS (
                SELECT floor(lat / 0.0045)::INT AS ci, floor(lon / 0.006)::INT AS cj, count(*) AS incidencias,
                       string_agg(DISTINCT tipo, ', ' ORDER BY tipo) AS tipos,
                       mode(tipo) AS tipo_principal
                FROM {S('incidencia')} WHERE ts >= '{MES_INI}' AND ts < '{MES_FIN}' GROUP BY 1, 2)
            SELECT round((ci + 0.5) * 0.0045, 4) AS lat_centro, round((cj + 0.5) * 0.006, 4) AS lon_centro,
                   coalesce(i.incidencias, 0) AS incidencias, i.tipo_principal, i.tipos,
                   coalesce(t.lecturas, 0) AS lecturas, round(100 * t.frac_fuera, 1) AS pct_fuera_corredor,
                   round(t.desvio_medio_m, 0) AS desvio_medio_m
            FROM celdas_t t FULL OUTER JOIN celdas_i i USING (ci, cj)
            WHERE t.lecturas >= 200 OR i.incidencias > 0   -- las celdas con incidencias salen aunque tengan poco tráfico
            ORDER BY incidencias DESC, pct_fuera_corredor DESC) TO '{g}/p3_tramos_conflictivos.parquet' (FORMAT parquet)""")
        self.medidas["gold_p3_s"] = time.perf_counter() - t0

        # P4 · cruce: tiempo de entrega (PostgreSQL) y batería consumida (MongoDB) por tipo de envío y distancia
        self.q(f"""COPY (
            SELECT ts.nombre AS tipo_servicio,
                   CASE WHEN p.distancia_km < 3 THEN '1) <3 km' WHEN p.distancia_km < 6 THEN '2) 3-6 km'
                        ELSE '3) >=6 km' END AS tramo_distancia,
                   count(*) AS entregas,
                   round(avg(date_diff('second', p.fecha_solicitud, e.hora_entrega)) / 60.0, 1) AS tiempo_medio_min,
                   round(avg(v.bateria_consumida), 1) AS bateria_media_pct,
                   round(avg(p.peso_kg), 2) AS peso_medio_kg,
                   round(100.0 * avg((e.hora_entrega > p.hora_prometida)::INT), 1) AS pct_fuera_de_plazo
            FROM {S('pedido')} p
            JOIN {S('entrega')} e USING (pedido_id)
            JOIN {S('vuelo')} v USING (entrega_id)
            JOIN {S('tipo_servicio')} ts USING (tipo_servicio_id)
            WHERE p.estado = 'entregado' AND e.hora_entrega >= '{MES_INI}' AND e.hora_entrega < '{MES_FIN}'
            GROUP BY ALL ORDER BY tipo_servicio, tramo_distancia) TO '{g}/p4_tiempo_bateria.parquet' (FORMAT parquet)""")

        # P5 · estado de la flota en este momento: tabla pequeña que se refresca cada 30 s y se lee en milisegundos
        self.q(f"""COPY (
            WITH ultima AS (
                SELECT dron_id, ts, estado AS estado_telemetria, bateria_pct
                FROM {tele} WHERE fecha = CAST('{AHORA}' AS DATE) AND ts <= '{AHORA}'
                QUALIFY row_number() OVER (PARTITION BY dron_id ORDER BY ts DESC) = 1)
            SELECT d.dron_id, d.base_id, d.estado AS estado_registro, m.carga_max_kg, m.autonomia_km,
                   u.ts AS ultima_lectura, u.estado_telemetria, u.bateria_pct,
                   round(m.autonomia_km * u.bateria_pct / 100, 1) AS alcance_km,
                   CASE WHEN d.estado <> 'operativo' THEN 'no: ' || d.estado
                        WHEN u.ts IS NULL OR u.ts < TIMESTAMP '{AHORA}' - INTERVAL {LATIDO_MAX_MIN} MINUTE THEN 'no: sin señal'
                        WHEN u.estado_telemetria NOT IN ('en_base','cargando') THEN 'no: en vuelo'
                        WHEN u.bateria_pct < {BATERIA_MIN_DISPONIBLE} THEN 'no: batería < {BATERIA_MIN_DISPONIBLE} %'
                        ELSE 'sí' END AS disponible
            FROM {S('dron')} d JOIN {S('modelo_dron')} m USING (modelo_id) LEFT JOIN ultima u USING (dron_id)
            ORDER BY d.base_id, d.dron_id) TO '{g}/p5_estado_flota.parquet' (FORMAT parquet)""")
        self.q(f"""COPY (
            WITH flota AS (SELECT * FROM read_parquet('{g}/p5_estado_flota.parquet') WHERE disponible = 'sí'),
            pendientes AS (SELECT * FROM {S('pedido')} WHERE estado = 'pendiente' AND fecha_solicitud <= '{AHORA}')
            SELECT b.base_id, b.nombre AS base,
                   (SELECT count(*) FROM pendientes p WHERE p.base_id = b.base_id) AS pedidos_pendientes,
                   (SELECT count(*) FROM flota f WHERE f.base_id = b.base_id) AS drones_disponibles,
                   (SELECT count(*) FROM pendientes p WHERE p.base_id = b.base_id AND NOT EXISTS (
                        SELECT 1 FROM flota f WHERE f.base_id = p.base_id AND f.carga_max_kg >= p.peso_kg
                          AND f.alcance_km >= 2 * p.distancia_km * {MARGEN_ALCANCE})) AS pendientes_sin_dron_capaz
            FROM {S('base')} b ORDER BY b.base_id) TO '{g}/p5_cobertura_bases.parquet' (FORMAT parquet)""")

        for f in sorted(g.glob("*.parquet")):
            print(f"  gold/{f.name:<30} {self.n(f):>6,} filas")

    def catalogo(self):
        cat = duckdb.connect(str(self.lago / "catalogo.duckdb"))
        for capa in (self.silver, self.gold):
            for f in sorted(capa.glob("*.parquet")):
                cat.execute(f"CREATE OR REPLACE VIEW {capa.name}_{f.stem} AS SELECT * FROM read_parquet('{f.resolve().as_posix()}')")
        cat.execute(f"CREATE OR REPLACE VIEW silver_telemetria AS SELECT * FROM read_parquet('{(self.silver / 'telemetria').resolve().as_posix()}/*/*.parquet', hive_partitioning=true)")
        n = cat.execute("SELECT count(*) FROM duckdb_views() WHERE NOT internal").fetchall()[0][0]
        cat.close()
        print(f"\nCatálogo: lago/catalogo.duckdb con {n} vistas (silver_* y gold_*)")
