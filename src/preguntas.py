"""Responde a las cinco preguntas de AeroExpress leyendo solo la capa gold del lago."""
import time
from pathlib import Path

import duckdb

PREGUNTAS = [
    ("P1", "Detalle", "¿Qué pedidos se entregaron en noviembre con más de 10 minutos de retraso sobre la hora prometida?",
     "SELECT pedido_id, cliente, tipo_cliente, tipo_servicio, dron_id, strftime(hora_prometida, '%d/%m %H:%M') AS prometida, "
     "strftime(hora_entrega, '%d/%m %H:%M') AS entregada, retraso_min FROM gold_p1 ORDER BY retraso_min DESC LIMIT 10",
     "SELECT count(*) || ' pedidos con más de 10 min de retraso; retraso medio ' || round(avg(retraso_min),1) || ' min' FROM gold_p1"),
    ("P2", "Resumen", "¿Cuántas entregas hizo cada dron en noviembre y cuántos ingresos generó?",
     "SELECT puesto, dron_id, base, modelo, entregas, ingresos_eur FROM gold_p2 ORDER BY puesto LIMIT 10",
     "SELECT count(*) || ' drones; ' || sum(entregas) || ' entregas; ' || sum(ingresos_eur) || ' EUR en total' FROM gold_p2"),
    ("P3", "Resumen", "¿Qué tramos de la zona (celdas de unos 500 m) acumulan más incidencias y más vuelo fuera del corredor autorizado?",
     "SELECT lat_centro, lon_centro, incidencias, tipo_principal, lecturas, pct_fuera_corredor, desvio_medio_m "
     "FROM gold_p3 ORDER BY incidencias DESC, pct_fuera_corredor DESC LIMIT 10",
     "SELECT count(*) || ' celdas con tráfico; ' || sum(incidencias) || ' incidencias localizadas' FROM gold_p3"),
    ("P4", "Cruce", "¿Cómo varían el tiempo de entrega (PostgreSQL) y la batería consumida (MongoDB) según el tipo de envío y la distancia?",
     "SELECT * FROM gold_p4 ORDER BY tipo_servicio, tramo_distancia",
     None),
    ("P5", "En segundos", "¿Hay ahora (30/11 20:45) drones disponibles suficientes para los pedidos pendientes de cada base?",
     "SELECT * FROM gold_p5_bases",
     "SELECT string_agg(dron_id || ' ' || disponible, ' · ') FROM gold_p5_flota WHERE disponible <> 'sí' AND estado_registro = 'operativo'"),
]


def responder(gold: Path):
    con = duckdb.connect()
    for nombre, fichero in [("gold_p1", "p1_retrasos"), ("gold_p2", "p2_dron_mes"), ("gold_p3", "p3_tramos_conflictivos"),
                            ("gold_p4", "p4_tiempo_bateria"), ("gold_p5_flota", "p5_estado_flota"),
                            ("gold_p5_bases", "p5_cobertura_bases")]:
        con.execute(f"CREATE VIEW {nombre} AS SELECT * FROM read_parquet('{(gold / fichero).as_posix()}.parquet')")
    print("\n" + "=" * 100 + "\nRESPUESTAS A LAS CINCO PREGUNTAS (leídas de la capa gold)\n" + "=" * 100)
    for codigo, tipo, texto, sql, resumen in PREGUNTAS:
        print(f"\n{codigo} [{tipo}] {texto}")
        t0 = time.perf_counter()
        rel = con.sql(sql)
        rel.show(max_width=160, max_rows=12)
        ms = (time.perf_counter() - t0) * 1000
        if resumen:
            print("  → " + str(con.execute(resumen).fetchall()[0][0]))
        print(f"  (consulta sobre gold en {ms:.0f} ms)")
    falta = con.execute("SELECT sum(greatest(pedidos_pendientes - drones_disponibles, 0)), sum(pendientes_sin_dron_capaz) FROM gold_p5_bases").fetchall()[0]
    print(f"\nP5 → faltan {falta[0]} drones para cubrir los pendientes; {falta[1]} pedidos no tienen ahora ningún dron disponible con carga y alcance suficientes.")


if __name__ == "__main__":
    responder(Path("lago/gold"))
