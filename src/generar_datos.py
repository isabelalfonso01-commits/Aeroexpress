"""
Generador sintético de datos de AeroExpress (Grupo 3).

Simula un mes de operación (noviembre de 2026) de una red de reparto con drones en el
área metropolitana de Vigo, hasta el instante AHORA (30/11/2026 20:45), y escribe:

  <salida>/fuentes/operativo/*.csv           extracción diaria de PostgreSQL (con suciedad)
  <salida>/fuentes/telemetria/*.jsonl        lecturas de los drones, una por línea (con suciedad)
  <salida>/fuentes/vuelos/*.jsonl            documentos de vuelo exportados de MongoDB (sin telemetría)
  <salida>/neon/02_datos.sql                 INSERT limpios para cargar en Neon tras 01_ddl.sql
  <salida>/mongo/vuelos.json                 documentos limpios con telemetría embebida, para Atlas

Es determinista: la misma semilla produce exactamente los mismos ficheros.
Uso:  python src/generar_datos.py --semilla 42 --salida datos
"""
import argparse
import csv
import json
import math
import random
from datetime import datetime, timedelta
from pathlib import Path

INICIO = datetime(2026, 11, 1)
DIAS = 30
AHORA = datetime(2026, 11, 30, 20, 45)
LAT_MIN, LAT_MAX, LON_MIN, LON_MAX = 42.10, 42.36, -8.90, -8.55
RECARGA_PCT_MIN = 2.5          # % de batería que se recarga por minuto en la base
INTERVALO_TELEMETRIA_S = 10    # en el negocio real es 1 s; el prototipo muestrea cada 10 s
INTERVALO_LATIDO_MIN = 10      # lectura de estado de un dron parado en su base
CORREDOR_M = 50                # anchura del corredor autorizado a cada lado de la ruta

BASES = [  # id, nombre, municipio, lat, lon, cuota de pedidos
    (1, "Vigo Centro", "Vigo", 42.2335, -8.7180, 0.45),
    (2, "Vigo Navia", "Vigo", 42.2035, -8.7655, 0.33),
    (3, "Redondela", "Redondela", 42.2835, -8.6105, 0.22),
]
MODELOS = [  # id, nombre, carga máx. kg, autonomía km (100 %), batería Wh
    (1, "AX-S", 2.5, 20.0, 450),
    (2, "AX-M", 5.0, 26.0, 800),
    (3, "AX-L", 8.0, 22.0, 1000),
]
TIPOS_SERVICIO = [  # id, nombre, plazo en min, precio base, precio por km
    (1, "express", 25, 6.50, 0.90),
    (2, "urgente", 40, 4.90, 0.70),
    (3, "estandar", 75, 3.50, 0.50),
]
TIPOS_CLIENTE = [(1, "particular"), (2, "restaurante"), (3, "comercio"), (4, "taller"), (5, "industria")]
PESO_FRECUENCIA = {1: 1.0, 2: 5.0, 3: 2.0, 4: 2.5, 5: 3.0}   # cuánto pide cada tipo de cliente
REPARTO_TIPO_CLIENTE = [0.62, 0.14, 0.12, 0.08, 0.04]

# Puntos conflictivos: obligan a desviarse o generan incidencias
PUNTOS = [  # nombre, lat, lon, radio m, prob. de desvío, desvío mín./máx. m, motivo
    ("Aeropuerto de Peinador", 42.2318, -8.6268, 1200, 0.85, 140, 320, "zona_restringida_aeropuerto"),
    ("Puerto de Vigo", 42.2425, -8.7275, 900, 0.35, 60, 160, "gruas_portuarias"),
    ("Puente de Rande", 42.2870, -8.6610, 1000, 0.45, 70, 200, "turbulencia_puente"),
]
MUNICIPIOS = [  # nombre, lat, lon, códigos postales
    ("Vigo", 42.2328, -8.7226, ["36201", "36202", "36203", "36204", "36205", "36206", "36207", "36208", "36209", "36210", "36211", "36213", "36214"]),
    ("Redondela", 42.2834, -8.6097, ["36800"]),
    ("Mos", 42.1950, -8.6300, ["36416"]),
    ("Cangas", 42.2640, -8.7830, ["36940"]),
    ("Moaña", 42.2790, -8.7360, ["36950"]),
    ("Nigrán", 42.1420, -8.8060, ["36350"]),
    ("O Porriño", 42.1610, -8.6190, ["36400"]),
    ("Soutomaior", 42.3290, -8.5740, ["36691"]),
    ("Chapela", 42.2700, -8.6720, ["36320"]),
]
CALLES = ["Rúa do Príncipe", "Gran Vía", "Avenida de Castelao", "Rúa Urzaiz", "Avenida de Madrid",
          "Rúa de Pizarro", "Avenida de Europa", "Rúa Venezuela", "Camiño Real", "Rúa da Igrexa",
          "Avenida de Galicia", "Rúa do Mar", "Rúa Ramón Nieto", "Avenida da Florida", "Rúa Toledo",
          "Rúa Coruña", "Estrada de Valadares", "Rúa Faisán", "Avenida de Samil", "Rúa Barcelona"]
NOMBRES = ["Lucía", "Martín", "Sofía", "Hugo", "Paula", "Daniel", "Carmen", "Pablo", "Laura", "Diego",
           "Marta", "Adrián", "Sara", "Álvaro", "Noa", "Iago", "Uxía", "Brais", "Antía", "Xoán"]
APELLIDOS = ["García", "Fernández", "Rodríguez", "González", "López", "Martínez", "Pérez", "Sánchez",
             "Vázquez", "Castro", "Domínguez", "Lorenzo", "Otero", "Comesaña", "Pereira", "Rial"]
EMPRESAS = {2: ["Restaurante", "Pizzería", "Marisquería", "Taberna", "Hamburguesería"],
            3: ["Farmacia", "Librería", "Ferretería", "Floristería", "Electrónica"],
            4: ["Talleres", "Recambios", "Autos", "Motor"],
            5: ["Industrias", "Conservas", "Metalúrgica", "Componentes", "Naval"]}
PERFIL_HORARIO = {8: 4, 9: 6, 10: 7, 11: 8, 12: 10, 13: 16, 14: 15, 15: 8, 16: 7, 17: 8,
                  18: 9, 19: 11, 20: 17, 21: 15, 22: 6}
DIAS_TEMPORAL = {12, 13, 24}


# ---------------------------------------------------------------- utilidades geográficas
def metros(lat1, lon1, lat2, lon2):
    """Distancia aproximada en metros (proyección equirrectangular, suficiente a esta escala)."""
    x = (lon2 - lon1) * math.cos(math.radians((lat1 + lat2) / 2)) * 111_320
    y = (lat2 - lat1) * 110_540
    return math.hypot(x, y)


def distancia_a_segmento(lat, lon, a, b):
    ax, ay = 0.0, 0.0
    k = math.cos(math.radians(a[0])) * 111_320
    bx, by = (b[1] - a[1]) * k, (b[0] - a[0]) * 110_540
    px, py = (lon - a[1]) * k, (lat - a[0]) * 110_540
    L2 = bx * bx + by * by
    t = 0.0 if L2 == 0 else max(0.0, min(1.0, (px * bx + py * by) / L2))
    return math.hypot(px - t * bx, py - t * by)


def desplazar(lat, lon, d_norte_m, d_este_m):
    return lat + d_norte_m / 110_540, lon + d_este_m / (111_320 * math.cos(math.radians(lat)))


def poisson(rng, lam):
    L, k, p = math.exp(-lam), 0, 1.0
    while True:
        p *= rng.random()
        if p <= L:
            return k
        k += 1


def fmt(ts):
    return ts.strftime("%Y-%m-%d %H:%M:%S") if ts else ""


def iso(ts):
    return ts.strftime("%Y-%m-%dT%H:%M:%S")


# ---------------------------------------------------------------- generación
class Generador:
    def __init__(self, semilla, escala=1.0):
        self.rng = random.Random(semilla)
        self.semilla, self.escala = semilla, escala
        self.clientes, self.direcciones, self.drones = [], [], []
        self.pedidos, self.entregas, self.pagos = [], [], []
        self.vuelos, self.telemetria = [], []
        self.viento_dia = {}

    # -- maestros
    def maestros(self):
        r = self.rng
        dir_id = 0
        for cid in range(1, int(1800 * self.escala) + 1):
            tipo = r.choices([t[0] for t in TIPOS_CLIENTE], REPARTO_TIPO_CLIENTE)[0]
            if tipo == 1:
                nombre = f"{r.choice(NOMBRES)} {r.choice(APELLIDOS)} {r.choice(APELLIDOS)}"
            else:
                nombre = f"{r.choice(EMPRESAS[tipo])} {r.choice(APELLIDOS)}" + (" S.L." if r.random() < 0.6 else "")
            email = f"cliente{cid:05d}@example.com"
            alta = INICIO - timedelta(days=r.randint(1, 700))
            self.clientes.append(dict(cliente_id=cid, tipo_cliente_id=tipo, nombre=nombre, email=email,
                                      telefono=f"6{r.randint(10000000, 99999999)}", fecha_alta=alta.date().isoformat()))
            base = r.choices(BASES, [b[5] for b in BASES])[0]
            for _ in range(1 if r.random() < 0.8 else 2):
                while True:
                    rad = 0.8 + 7.4 * r.random() ** 1.3
                    ang = r.uniform(0, 2 * math.pi)
                    lat, lon = desplazar(base[3], base[4], rad * 1000 * math.sin(ang), rad * 1000 * math.cos(ang))
                    if LAT_MIN < lat < LAT_MAX and LON_MIN < lon < LON_MAX:
                        break
                mun = min(MUNICIPIOS, key=lambda m: metros(lat, lon, m[1], m[2]))
                dir_id += 1
                self.direcciones.append(dict(direccion_id=dir_id, cliente_id=cid,
                                             calle=f"{r.choice(CALLES)}, {r.randint(1, 180)}",
                                             codigo_postal=r.choice(mun[3]), municipio=mun[0],
                                             lat=round(lat, 6), lon=round(lon, 6)))
        # flota: 24 drones; 3 entran en mantenimiento a final de mes y 1 causa baja
        plan = {1: [1, 1, 2, 2, 2, 2, 3, 3], 2: [1, 1, 2, 2, 2, 3, 3], 3: [1, 2, 2, 2, 3]}
        n = 0
        for base_id, modelos in plan.items():
            cuantos = max(2, round(len(modelos) * self.escala))
            for m in (modelos * (cuantos // len(modelos) + 1))[:cuantos]:
                n += 1
                self.drones.append(dict(dron_id=f"AX-{n:03d}", modelo_id=m, base_id=base_id,
                                        matricula=f"ES-UAS-{4100 + n}", fecha_alta="2025-03-01",
                                        estado="operativo", hasta=None))
        por_id = {x["dron_id"]: x for x in self.drones}
        for dron_id, dia in (("AX-004", 26), ("AX-011", 28), ("AX-017", 27)):
            if dron_id in por_id:
                por_id[dron_id]["estado"] = "mantenimiento"
                por_id[dron_id]["hasta"] = INICIO + timedelta(days=dia - 1, hours=7)
        if "AX-014" in por_id:
            por_id["AX-014"]["estado"], por_id["AX-014"]["hasta"] = "baja", INICIO + timedelta(days=9, hours=7)
        self.modelo = {m[0]: m for m in MODELOS}
        self.base = {b[0]: b for b in BASES}

    def viento(self, ts):
        dia = ts.day
        if dia not in self.viento_dia:
            base = self.rng.uniform(48, 62) if dia in DIAS_TEMPORAL else min(40, max(3, self.rng.gauss(15, 6)))
            self.viento_dia[dia] = base
        return self.viento_dia[dia] * (0.8 + 0.4 * ((ts.hour * 7919 + dia * 104729) % 100) / 100)

    # -- pedidos y despacho
    def operacion(self):
        r = self.rng
        frecuencia = [PESO_FRECUENCIA[c["tipo_cliente_id"]] for c in self.clientes]
        dirs_cliente = {}
        for d in self.direcciones:
            dirs_cliente.setdefault(d["cliente_id"], []).append(d)
        pid, eid = 0, 0
        for dia in range(DIAS):
            fecha = INICIO + timedelta(days=dia)
            # estado de los drones al empezar el día: batería llena, libres a las 08:00
            estado = {d["dron_id"]: {"libre": fecha.replace(hour=8), "bat": 100.0} for d in self.drones}
            llegadas = []
            factor = 1.25 if fecha.weekday() >= 5 else 1.0
            for h, lam in PERFIL_HORARIO.items():
                for _ in range(poisson(r, lam * 1.45 * factor * self.escala)):
                    llegadas.append(fecha.replace(hour=h) + timedelta(seconds=r.randint(0, 3599)))
            for sol in sorted(llegadas):
                if sol > AHORA:
                    break
                cli = r.choices(self.clientes, frecuencia)[0]
                dest = r.choice(dirs_cliente[cli["cliente_id"]])
                base = min(BASES, key=lambda b: metros(dest["lat"], dest["lon"], b[3], b[4]))
                dist = round(max(0.5, metros(base[3], base[4], dest["lat"], dest["lon"]) / 1000 * 1.12), 2)
                t = cli["tipo_cliente_id"]
                categoria = {1: r.choice(["paquete", "compra", "comida"]), 2: "comida", 3: r.choice(["compra", "paquete"]),
                             4: "recambio", 5: r.choice(["recambio", "paquete"])}[t]
                peso = round({"comida": r.uniform(0.4, 2.5), "recambio": r.uniform(0.5, 6.0),
                              "compra": r.uniform(0.3, 4.0), "paquete": r.uniform(0.2, 4.5)}[categoria], 2)
                if categoria == "comida":
                    ts_id = r.choices([1, 2], [0.7, 0.3])[0]
                elif categoria == "recambio":
                    ts_id = r.choices([1, 2, 3], [0.25, 0.6, 0.15])[0]
                else:
                    ts_id = r.choices([1, 2, 3], [0.1, 0.35, 0.55])[0]
                serv = TIPOS_SERVICIO[ts_id - 1]
                importe = round(serv[3] + serv[4] * dist + (1.5 if peso > 3 else 0), 2)
                pid += 1
                ped = dict(pedido_id=pid, cliente_id=cli["cliente_id"], direccion_id=dest["direccion_id"],
                           base_id=base[0], tipo_servicio_id=ts_id, categoria=categoria, peso_kg=peso,
                           distancia_km=dist, importe=importe, fecha_solicitud=sol,
                           hora_prometida=sol + timedelta(minutes=serv[2]), estado=None)
                self.pedidos.append(ped)
                metodo = (r.choice(["tarjeta", "tarjeta", "bizum"]) if t == 1 else r.choice(["factura", "tarjeta"]))
                pago = dict(pago_id=pid, pedido_id=pid, metodo=metodo, importe=importe,
                            fecha_pago=sol + timedelta(seconds=r.randint(5, 60)), estado=None)
                self.pagos.append(pago)
                v = self.viento(sol)
                if (v > 50 and r.random() < 0.7) or r.random() < 0.012:
                    ped["estado"], pago["estado"] = "cancelado", "reembolsado"
                    continue
                # el envío está listo para despegar tras prepararlo en origen (la comida tarda más)
                preparacion = timedelta(minutes=r.uniform(6, 14) if categoria == "comida" else r.uniform(3, 8))
                if r.random() < 0.07:   # el comercio se retrasa al preparar el envío (cola larga)
                    preparacion += timedelta(minutes=r.expovariate(1 / 14))
                # elegir el dron que antes puede despegar con batería suficiente
                mejor = None
                for d in self.drones:
                    if d["base_id"] != base[0] or (d["hasta"] and d["hasta"] <= sol):
                        continue
                    m = self.modelo[d["modelo_id"]]
                    if m[2] < peso or m[3] < 2 * dist * 1.2:
                        continue
                    consumo = 2 * dist * (100 / m[3]) * (0.85 + 0.03 * peso) * (1 + v / 100)
                    necesaria = consumo * 1.15 + 15
                    if necesaria > 100:      # no le da para volver con reserva: no se le asigna
                        continue
                    e = estado[d["dron_id"]]
                    t0 = max(sol + preparacion, e["libre"])
                    bat_t0 = min(100.0, e["bat"] + RECARGA_PCT_MIN * (t0 - e["libre"]).total_seconds() / 60)
                    listo = t0 + timedelta(minutes=max(0.0, (necesaria - bat_t0) / RECARGA_PCT_MIN))
                    bat_listo = min(100.0, bat_t0 + RECARGA_PCT_MIN * (listo - t0).total_seconds() / 60)
                    clave = (listo, -bat_listo, r.random())   # a igualdad, el de más batería; si no, al azar
                    if mejor is None or clave < mejor[4]:
                        mejor = (listo, d, consumo, bat_listo, clave)
                if mejor is None:
                    ped["estado"], pago["estado"] = "cancelado", "reembolsado"
                    continue
                despegue, dron, consumo, bat_ini, _ = mejor
                vel = max(35.0, 58 - 0.25 * v + r.gauss(0, 2))
                ida = timedelta(minutes=dist / vel * 60)
                consumo = max(5.0, consumo + r.gauss(0, 1.5))
                bat_fin = round(bat_ini - consumo, 1)
                aborta = r.random() < (0.004 + (0.02 if v > 40 else 0))
                entrega_t = despegue + ida + timedelta(minutes=1)
                regreso = entrega_t + timedelta(minutes=1) + ida
                if aborta:
                    entrega_t, regreso = None, despegue + ida * r.uniform(0.3, 0.8)
                    bat_fin = round(bat_ini - consumo * 0.5, 1)
                estado[dron["dron_id"]] = {"libre": regreso + timedelta(minutes=60 if aborta else 0), "bat": bat_fin}
                if despegue > AHORA:
                    ped["estado"], pago["estado"] = "pendiente", "autorizado"
                    continue
                eid += 1
                en_vuelo = regreso > AHORA
                ent = dict(entrega_id=eid, pedido_id=pid, dron_id=dron["dron_id"],
                           hora_asignacion=sol + timedelta(seconds=r.randint(20, 90)), hora_despegue=despegue,
                           hora_entrega=entrega_t if (entrega_t and entrega_t <= AHORA) else None,
                           hora_regreso=None if en_vuelo else regreso,
                           estado="en_vuelo" if en_vuelo else ("abortada" if aborta else "completada"))
                self.entregas.append(ent)
                if aborta:
                    ped["estado"], pago["estado"] = "fallido", "reembolsado"
                elif ent["hora_entrega"] is None:
                    ped["estado"], pago["estado"] = "en_reparto", "autorizado"
                else:
                    ped["estado"], pago["estado"] = "entregado", "cobrado"
                self.vuelo(ent, ped, dron, base, dest, despegue, ida, entrega_t, regreso, bat_ini, bat_fin, v, aborta)

    # -- vuelo: telemetría e incidencias
    def vuelo(self, ent, ped, dron, base, dest, despegue, ida, entrega_t, regreso, bat_ini, bat_fin, v, aborta):
        r = self.rng
        a, b = (base[3], base[4]), (dest["lat"], dest["lon"])
        dn, de = (b[0] - a[0]) * 110_540, (b[1] - a[1]) * 111_320 * math.cos(math.radians(a[0]))
        largo = math.hypot(dn, de) or 1.0
        perp = (-de / largo, dn / largo)   # vector unitario perpendicular (norte, este)
        desvios, incidencias = [], []
        for nombre, plat, plon, radio, p, dmin, dmax, motivo in PUNTOS:
            if distancia_a_segmento(plat, plon, a, b) < radio and r.random() < p:
                desvios.append((plat, plon, radio, r.uniform(dmin, dmax) * r.choice([-1, 1]), motivo))
        total = (regreso - despegue).total_seconds()
        lecturas, t = [], 0
        while t <= total:
            ts = despegue + timedelta(seconds=t)
            if ts > AHORA:
                break
            if aborta:
                f, fase = t / total * 0.6, "en_ruta"
            elif ts <= despegue + ida:
                f, fase = t / ida.total_seconds(), "en_ruta"
            elif entrega_t and ts <= entrega_t + timedelta(minutes=1):
                f, fase = 1.0, "entregando"
            else:
                f, fase = 1 - (ts - entrega_t - timedelta(minutes=1)).total_seconds() / ida.total_seconds(), "regreso"
            f = max(0.0, min(1.0, f))
            lat, lon = a[0] + (b[0] - a[0]) * f, a[1] + (b[1] - a[1]) * f
            for plat, plon, radio, mag, _ in desvios:
                d = metros(lat, lon, plat, plon)
                if d < radio:
                    off = mag * math.cos(math.pi / 2 * d / radio)
                    lat, lon = desplazar(lat, lon, perp[0] * off, perp[1] * off)
            lat, lon = desplazar(lat, lon, r.gauss(0, 4), r.gauss(0, 4))
            alt = 0 if f in (0.0,) else (15 if fase == "entregando" else round(r.uniform(85, 115)))
            bat = round(bat_ini - (bat_ini - bat_fin) * t / total, 1)
            lecturas.append(dict(dron_id=dron["dron_id"], entrega_id=ent["entrega_id"], ts=iso(ts),
                                 lat=round(lat, 6), lon=round(lon, 6), alt_m=alt,
                                 vel_kmh=0 if fase == "entregando" else round(r.uniform(48, 62), 1),
                                 bateria_pct=bat, viento_kmh=round(v + r.gauss(0, 3), 1), estado=fase))
            t += INTERVALO_TELEMETRIA_S
        self.telemetria.extend(lecturas)
        if not lecturas:
            return

        def en(lect, **extra):
            return dict(tipo=extra.pop("tipo"), t={"$date": lect["ts"] + "Z"}, lat=lect["lat"], lon=lect["lon"],
                        gravedad=extra.pop("gravedad", 1), **extra)

        for plat, plon, radio, mag, motivo in desvios:
            cerca = [l for l in lecturas if metros(l["lat"], l["lon"], plat, plon) < radio * 0.3]
            if cerca and abs(mag) > CORREDOR_M and r.random() < 0.7:
                incidencias.append(en(r.choice(cerca), tipo="desvio_corredor", gravedad=1,
                                      desvio_m=round(abs(mag)), motivo=motivo))
            if cerca and motivo == "turbulencia_puente" and v > 18 and r.random() < 0.65:
                incidencias.append(en(r.choice(cerca), tipo="viento_fuerte", gravedad=2,
                                      rafaga_kmh=round(v * r.uniform(1.4, 1.9))))
            if cerca and motivo == "gruas_portuarias" and r.random() < 0.30:
                incidencias.append(en(r.choice(cerca), tipo="obstaculo", gravedad=2,
                                      descripcion=r.choice(["grúa portuaria", "bandada de gaviotas"]),
                                      foto_url=f"s3://aeroexpress-incidencias/{ent['entrega_id']}.jpg"))
        if v > 35 and r.random() < 0.08:
            incidencias.append(en(r.choice(lecturas), tipo="viento_fuerte", gravedad=2, rafaga_kmh=round(v * 1.5)))
        if r.random() < 0.006:
            incidencias.append(en(r.choice(lecturas), tipo="perdida_gps", gravedad=1, duracion_s=r.randint(3, 40)))
        if r.random() < 0.004:
            incidencias.append(en(r.choice(lecturas), tipo="obstaculo", gravedad=1,
                                  descripcion=r.choice(["cableado", "arbolado", "bandada de aves"])))
        if bat_fin < 18:
            incidencias.append(en(lecturas[-1], tipo="bateria_baja", gravedad=2, bateria_pct=bat_fin))
        if aborta:
            incidencias.append(en(lecturas[-1], tipo="aterrizaje_emergencia", gravedad=3,
                                  causa=r.choice(["fallo_motor", "rafaga", "perdida_enlace"]),
                                  codigo_error=f"E{r.randint(100, 999)}"))
        if ent["estado"] == "en_vuelo":
            return   # el documento de vuelo se cierra al aterrizar: aún no existe
        doc = {"entrega_id": ent["entrega_id"], "dron_id": dron["dron_id"], "base_id": base[0],
               "inicio": {"$date": iso(despegue) + "Z"}, "fin": {"$date": iso(regreso) + "Z"},
               "estado": "abortado" if aborta else "completado",
               "ruta_autorizada": {"type": "LineString", "coordinates": [[a[1], a[0]], [b[1], b[0]]]},
               "corredor_m": CORREDOR_M, "distancia_km": ped["distancia_km"],
               "bateria": {"inicio": round(bat_ini, 1), "fin": bat_fin},
               "clima": {"viento_kmh": round(v, 1), "temperatura_c": round(r.uniform(6, 17), 1)},
               "incidencias": incidencias}
        self.vuelos.append(doc)

    # -- latidos de estado de los drones parados en su base
    def latidos(self):
        r = self.rng
        por_dron = {}
        for e in self.entregas:
            por_dron.setdefault(e["dron_id"], []).append(e)
        bat_fin = {}
        for l in self.telemetria:
            bat_fin[l["entrega_id"]] = l["bateria_pct"]
        for d in self.drones:
            base = self.base[d["base_id"]]
            vuelos = sorted(por_dron.get(d["dron_id"], []), key=lambda e: e["hora_despegue"])
            for dia in range(DIAS):
                ts = INICIO + timedelta(days=dia, hours=7, minutes=30)
                fin = INICIO + timedelta(days=dia, hours=23)
                while ts <= min(fin, AHORA):
                    if d["hasta"] and ts >= d["hasta"]:
                        if d["estado"] == "mantenimiento":
                            self.telemetria.append(dict(dron_id=d["dron_id"], entrega_id=None, ts=iso(ts),
                                                        lat=base[3], lon=base[4], alt_m=0, vel_kmh=0,
                                                        bateria_pct=100.0, viento_kmh=None, estado="mantenimiento"))
                        ts += timedelta(minutes=INTERVALO_LATIDO_MIN)
                        continue
                    volando, bat = False, 100.0
                    for e in vuelos:
                        if e["hora_despegue"].date() != ts.date() or e["hora_despegue"] > ts:
                            continue
                        fin_v = e["hora_regreso"] or AHORA + timedelta(hours=1)
                        if ts < fin_v:
                            volando = True
                            break
                        bat = min(100.0, bat_fin.get(e["entrega_id"], 50) + RECARGA_PCT_MIN * (ts - fin_v).total_seconds() / 60)
                    if not volando:
                        self.telemetria.append(dict(dron_id=d["dron_id"], entrega_id=None, ts=iso(ts),
                                                    lat=round(base[3] + r.gauss(0, 0.00002), 6),
                                                    lon=round(base[4] + r.gauss(0, 0.00002), 6), alt_m=0, vel_kmh=0,
                                                    bateria_pct=round(bat, 1), viento_kmh=None,
                                                    estado="en_base" if bat >= 99.9 else "cargando"))
                    ts += timedelta(minutes=INTERVALO_LATIDO_MIN)

    # ------------------------------------------------------------ escritura
    def escribir(self, salida: Path):
        r = random.Random(7)   # la suciedad usa su propia semilla para no alterar la simulación
        op = salida / "fuentes" / "operativo"
        op.mkdir(parents=True, exist_ok=True)
        sucio = {"pedido_duplicado": 0, "pedido_formato_b2b": 0, "entrega_duplicada": 0,
                 "entrega_reloj": 0, "entrega_huerfana": 0, "tele_duplicada": 0, "tele_gps_cero": 0,
                 "tele_gps_nulo": 0, "tele_bateria": 0, "vuelo_sin_clima": 0}

        def csv_out(nombre, filas, campos):
            with open(op / f"{nombre}.csv", "w", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=campos, extrasaction="ignore")
                w.writeheader()
                for x in filas:
                    w.writerow({k: (fmt(v) if isinstance(v, datetime) else ("" if v is None else v)) for k, v in x.items()})

        csv_out("tipo_cliente", [dict(tipo_cliente_id=a, nombre=b) for a, b in TIPOS_CLIENTE], ["tipo_cliente_id", "nombre"])
        csv_out("cliente", self.clientes, ["cliente_id", "tipo_cliente_id", "nombre", "email", "telefono", "fecha_alta"])
        csv_out("direccion", self.direcciones, ["direccion_id", "cliente_id", "calle", "codigo_postal", "municipio", "lat", "lon"])
        csv_out("base", [dict(base_id=b[0], nombre=b[1], municipio=b[2], lat=b[3], lon=b[4]) for b in BASES],
                ["base_id", "nombre", "municipio", "lat", "lon"])
        csv_out("modelo_dron", [dict(modelo_id=m[0], nombre=m[1], carga_max_kg=m[2], autonomia_km=m[3], bateria_wh=m[4]) for m in MODELOS],
                ["modelo_id", "nombre", "carga_max_kg", "autonomia_km", "bateria_wh"])
        csv_out("dron", self.drones, ["dron_id", "modelo_id", "base_id", "matricula", "fecha_alta", "estado"])
        csv_out("tipo_servicio", [dict(tipo_servicio_id=t[0], nombre=t[1], plazo_min=t[2], precio_base=t[3], precio_km=t[4]) for t in TIPOS_SERVICIO],
                ["tipo_servicio_id", "nombre", "plazo_min", "precio_base", "precio_km"])
        csv_out("pago", self.pagos, ["pago_id", "pedido_id", "metodo", "importe", "fecha_pago", "estado"])

        # pedidos: duplicados por reenvío del CDC y un lote B2B con fechas y estados en otro formato
        cped = ["pedido_id", "direccion_id", "base_id", "tipo_servicio_id", "categoria", "peso_kg",
                "distancia_km", "importe", "fecha_solicitud", "hora_prometida", "estado"]
        filas = []
        for p in self.pedidos:
            x = {k: p[k] for k in cped}
            x["fecha_solicitud"], x["hora_prometida"] = fmt(p["fecha_solicitud"]), fmt(p["hora_prometida"])
            if r.random() < 0.03:
                x["fecha_solicitud"] = p["fecha_solicitud"].strftime("%d/%m/%Y %H:%M:%S")
                x["hora_prometida"] = p["hora_prometida"].strftime("%d/%m/%Y %H:%M:%S")
                x["estado"] = p["estado"].upper() + " "
                sucio["pedido_formato_b2b"] += 1
            filas.append(x)
            if r.random() < 0.008:
                filas.append(dict(x)); sucio["pedido_duplicado"] += 1
        csv_out("pedido", filas, cped)

        cent = ["entrega_id", "pedido_id", "dron_id", "hora_asignacion", "hora_despegue", "hora_entrega", "hora_regreso", "estado"]
        filas = []
        for e in self.entregas:
            x = dict(e)
            if e["hora_entrega"] and r.random() < 0.004:
                x["hora_entrega"] = e["hora_despegue"] - timedelta(minutes=r.randint(2, 50)); sucio["entrega_reloj"] += 1
            filas.append(x)
            if r.random() < 0.008:
                filas.append(dict(x)); sucio["entrega_duplicada"] += 1
        for i in range(12):   # entregas cuyo pedido aún no ha llegado en la extracción
            e = dict(r.choice(self.entregas)); e["entrega_id"] = 900000 + i; e["pedido_id"] = 990000 + i
            filas.append(e); sucio["entrega_huerfana"] += 1
        csv_out("entrega", filas, cent)

        # telemetría: un fichero JSON Lines por día; duplicados (QoS 1), GPS a cero o nulo, batería fuera de rango
        tel = salida / "fuentes" / "telemetria"
        tel.mkdir(parents=True, exist_ok=True)
        # el 4 % de las lecturas de vuelo llega con retraso (cobertura móvil) y cae en el fichero
        # del día siguiente; desde el 20/11 los drones con número impar llevan el firmware 2.0,
        # que renombra bateria_pct a bat_pct y añade el campo firmware (cambio de esquema)
        por_dia = {}
        ultimo = (INICIO + timedelta(days=DIAS - 1)).strftime("%Y-%m-%d")
        for l in sorted(self.telemetria, key=lambda l: (l["ts"], l["dron_id"])):
            dia = l["ts"][:10]
            if l["entrega_id"] is not None and dia < ultimo and r.random() < 0.04:
                dia = (datetime.fromisoformat(dia) + timedelta(days=1)).strftime("%Y-%m-%d")
                sucio["tele_tardia"] = sucio.get("tele_tardia", 0) + 1
            por_dia.setdefault(dia, []).append(l)
        for dia, lecturas in por_dia.items():
            with open(tel / f"telemetria_{dia}.jsonl", "w", encoding="utf-8") as f:
                for l in lecturas:
                    x = dict(l)
                    if x["ts"] >= "2026-11-20" and int(x["dron_id"][-1]) % 2 == 1:
                        x["bat_pct"] = x.pop("bateria_pct"); x["firmware"] = "2.0"
                        sucio["tele_firmware_v2"] = sucio.get("tele_firmware_v2", 0) + 1
                    u = r.random()
                    if u < 0.003:
                        x["lat"], x["lon"] = 0.0, 0.0; sucio["tele_gps_cero"] += 1
                    elif u < 0.005:
                        x["lat"], x["lon"] = None, None; sucio["tele_gps_nulo"] += 1
                    elif u < 0.007:
                        x["bat_pct" if "bat_pct" in x else "bateria_pct"] = r.choice([-1.0, 255.0]); sucio["tele_bateria"] += 1
                    linea = json.dumps(x, ensure_ascii=False)
                    f.write(linea + "\n")
                    if r.random() < 0.015:
                        f.write(linea + "\n"); sucio["tele_duplicada"] += 1

        # vuelos exportados de MongoDB (sin la telemetría, que llega por su propio flujo)
        vue = salida / "fuentes" / "vuelos"
        vue.mkdir(parents=True, exist_ok=True)
        por_dia = {}
        for v in self.vuelos:
            por_dia.setdefault(v["inicio"]["$date"][:10], []).append(v)
        for dia, docs in por_dia.items():
            with open(vue / f"vuelos_{dia}.jsonl", "w", encoding="utf-8") as f:
                for v in docs:
                    x = dict(v)
                    if r.random() < 0.02:
                        x.pop("clima"); sucio["vuelo_sin_clima"] += 1
                    f.write(json.dumps(x, ensure_ascii=False) + "\n")

        self.escribir_neon(salida / "neon")
        self.escribir_mongo(salida / "mongo")
        filas = {}
        for f in sorted((salida / "fuentes").rglob("*.*")):
            n = sum(1 for _ in open(f, encoding="utf-8"))
            filas[str(f.relative_to(salida / "fuentes")).replace("\\", "/")] = n - 1 if f.suffix == ".csv" else n
        manifiesto = {"generador": "src/generar_datos.py", "semilla": self.semilla, "escala": self.escala,
                      "periodo": [INICIO.isoformat(), AHORA.isoformat()], "filas_totales": sum(filas.values()),
                      "suciedad": sucio, "filas_por_fichero": filas}
        (salida / "manifiesto.json").write_text(json.dumps(manifiesto, indent=2, ensure_ascii=False), encoding="utf-8")
        return sucio

    def escribir_neon(self, carpeta: Path):
        carpeta.mkdir(parents=True, exist_ok=True)

        def lit(v):
            if v is None or v == "":
                return "NULL"
            if isinstance(v, datetime):
                return f"'{fmt(v)}'"
            if isinstance(v, (int, float)):
                return str(v)
            return "'" + str(v).replace("'", "''") + "'"

        def bloque(f, tabla, campos, filas):
            for i in range(0, len(filas), 500):
                f.write(f"INSERT INTO {tabla} ({', '.join(campos)}) VALUES\n")
                f.write(",\n".join("(" + ", ".join(lit(x[c]) for c in campos) + ")" for x in filas[i:i + 500]))
                f.write(";\n")

        with open(carpeta / "02_datos.sql", "w", encoding="utf-8") as f:
            f.write("-- Datos limpios generados por src/generar_datos.py (ejecutar después de sql/01_ddl.sql)\nBEGIN;\n")
            bloque(f, "tipo_cliente", ["tipo_cliente_id", "nombre"], [dict(tipo_cliente_id=a, nombre=b) for a, b in TIPOS_CLIENTE])
            bloque(f, "cliente", ["cliente_id", "tipo_cliente_id", "nombre", "email", "telefono", "fecha_alta"], self.clientes)
            bloque(f, "direccion", ["direccion_id", "cliente_id", "calle", "codigo_postal", "municipio", "lat", "lon"], self.direcciones)
            bloque(f, "base", ["base_id", "nombre", "municipio", "lat", "lon"],
                   [dict(base_id=b[0], nombre=b[1], municipio=b[2], lat=b[3], lon=b[4]) for b in BASES])
            bloque(f, "modelo_dron", ["modelo_id", "nombre", "carga_max_kg", "autonomia_km", "bateria_wh"],
                   [dict(modelo_id=m[0], nombre=m[1], carga_max_kg=m[2], autonomia_km=m[3], bateria_wh=m[4]) for m in MODELOS])
            bloque(f, "dron", ["dron_id", "modelo_id", "base_id", "matricula", "fecha_alta", "estado"], self.drones)
            bloque(f, "tipo_servicio", ["tipo_servicio_id", "nombre", "plazo_min", "precio_base", "precio_km"],
                   [dict(tipo_servicio_id=t[0], nombre=t[1], plazo_min=t[2], precio_base=t[3], precio_km=t[4]) for t in TIPOS_SERVICIO])
            bloque(f, "pedido", ["pedido_id", "direccion_id", "base_id", "tipo_servicio_id", "categoria", "peso_kg",
                                 "distancia_km", "importe", "fecha_solicitud", "hora_prometida", "estado"], self.pedidos)
            bloque(f, "entrega", ["entrega_id", "pedido_id", "dron_id", "hora_asignacion", "hora_despegue", "hora_entrega",
                                  "hora_regreso", "estado"], self.entregas)
            bloque(f, "pago", ["pago_id", "pedido_id", "metodo", "importe", "fecha_pago", "estado"], self.pagos)
            f.write("COMMIT;\n")

    def escribir_mongo(self, carpeta: Path):
        carpeta.mkdir(parents=True, exist_ok=True)
        tele = {}
        for l in self.telemetria:
            if l["entrega_id"] is not None:
                tele.setdefault(l["entrega_id"], []).append(
                    {"t": {"$date": l["ts"] + "Z"}, "lat": l["lat"], "lon": l["lon"], "alt_m": l["alt_m"],
                     "vel_kmh": l["vel_kmh"], "bat": l["bateria_pct"]})
        with open(carpeta / "vuelos.json", "w", encoding="utf-8") as f:
            f.write("[\n")
            for i, v in enumerate(self.vuelos):
                doc = dict(v); doc["telemetria"] = tele.get(v["entrega_id"], [])
                f.write(("," if i else "") + json.dumps(doc, ensure_ascii=False) + "\n")
            f.write("]\n")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--semilla", type=int, default=42)
    ap.add_argument("--salida", default="datos")
    ap.add_argument("--escala", type=float, default=1.0, help="multiplica pedidos, clientes y drones (1 = unas 450 000 filas)")
    args = ap.parse_args(argv)
    g = Generador(args.semilla, args.escala)
    g.maestros()
    g.operacion()
    g.latidos()
    sucio = g.escribir(Path(args.salida))
    print(f"Generados con semilla {args.semilla}: {len(g.clientes)} clientes, {len(g.direcciones)} direcciones, "
          f"{len(g.drones)} drones, {len(g.pedidos)} pedidos, {len(g.entregas)} entregas, {len(g.pagos)} pagos, "
          f"{len(g.vuelos)} vuelos, {len(g.telemetria)} lecturas de telemetría")
    print("Suciedad inyectada:", ", ".join(f"{k}={v}" for k, v in sucio.items()))
    return g


if __name__ == "__main__":
    main()
