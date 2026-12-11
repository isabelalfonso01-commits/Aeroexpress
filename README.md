# AeroExpress · reparto urgente con drones (Grupo 3)

Proyecto final de **Bases de Datos y Big Data** (UIE, curso 2026-27). AeroExpress es una empresa ficticia
que reparte pedidos pequeños con drones desde tres bases del área de Vigo. Los pedidos, pagos y
entregas viven en PostgreSQL; cada vuelo genera telemetría GPS e incidencias que van a MongoDB y al lago.
Ambas fuentes se enlazan por `entrega_id`.
## Reparto del trabajo

| Miembro | Secciones de la memoria | Partes del prototipo |
|---|---|---|
| Isabel Alfonso Sánchez | 1, 7 y Anexo D | README, supuesto de volumen, coordinación del repositorio |
| Isabel Botana García | 2 y Anexo A | `sql/01_ddl.sql`, `sql/03_consultas.sql`, carga y capturas en Neon |
| Hugo Encinas Domínguez | 3, ficha 1 y Anexo B | `mongo/*.js`, carga y capturas en Atlas |
| Guillermo García Comesaña | 4 y fichas 2 a 4 | `src/lago.py` (bronze, silver, gold), figuras de arquitectura |
| Pablo Vales-Villamarín Barcón | 5 y Anexo C | `src/generar_datos.py`, `src/preguntas.py`, `run.py` |

Los ficheros se subieron al repositorio desde la cuenta de Isabel Alfonso (coordinación del repositorio);
la autoría de cada parte es la de esta tabla.
## Requisitos

- Python 3.10 o posterior (probado con 3.14)
- `pip install -r requirements.txt` (solo `duckdb`)

## Ejecutar el prototipo (un solo comando, desde un lago vacío)

```bash
pip install -r requirements.txt
python run.py
```

`run.py` borra `datos/` y `lago/`, genera las fuentes con semilla fija, construye
bronze → silver → gold con DuckDB y responde a las cinco preguntas. Tarda unos 10 s.

Opciones: `python run.py --semilla 42 --escala 1` (`--escala 2` duplica pedidos, clientes y drones).

> En Windows, clonad el repositorio en una ruta corta (por ejemplo `C:\ax`): las particiones del lago
> alargan las rutas y Windows limita las rutas a 260 caracteres.

## Los datos

Los datos son **sintéticos** y **no se suben al repositorio**: se regeneran con el generador y su semilla.

```bash
python src/generar_datos.py --semilla 42 --salida datos
```

| Fichero generado | Contenido |
|---|---|
| `datos/fuentes/operativo/*.csv` | extracción de las 10 tablas de PostgreSQL (con suciedad) |
| `datos/fuentes/telemetria/telemetria_AAAA-MM-DD.jsonl` | lecturas de los drones (≈ 450 000, con suciedad) |
| `datos/fuentes/vuelos/vuelos_AAAA-MM-DD.jsonl` | documentos de vuelo exportados de MongoDB |
| `datos/neon/02_datos.sql` | INSERT limpios para cargar en Neon |
| `datos/mongo/vuelos.json` | documentos limpios con telemetría embebida para Atlas |
| `datos/manifiesto.json` | filas por fichero y suciedad inyectada de cada tipo |

## Estructura

```
run.py                       comando único: genera, construye el lago y responde
src/generar_datos.py         generador reproducible (semilla, escala, suciedad documentada)
src/lago.py                  bronze -> silver (esquema y reglas de calidad) -> gold
src/preguntas.py             las cinco preguntas, leídas de gold
sql/01_ddl.sql               modelo relacional en 3FN (PostgreSQL / Neon)
sql/03_consultas.sql         consultas de P1 y P2 con JOIN, agregación, CTE y ventanas
mongo/01_coleccion_validador.js   colección "vuelos" con $jsonSchema
mongo/02_pipelines.js        pipelines de P3 y P4
mongo/03_indice_explain.js   índices justificados con explain (antes / después)
```

## Cargar las bases de datos del curso

1. **Neon** (DBeaver): ejecutar `sql/01_ddl.sql`, después `datos/neon/02_datos.sql` y por último `sql/03_consultas.sql`.
2. **Atlas** (mongosh): `use aeroexpress`, `load("mongo/01_coleccion_validador.js")`, después
   `mongoimport --uri "$ATLAS_URI" --db aeroexpress --collection vuelos --jsonArray --file datos/mongo/vuelos.json`,
   y luego `load("mongo/02_pipelines.js")` y `load("mongo/03_indice_explain.js")`.

Las cadenas de conexión van en variables de entorno o en un `.env` local, que **nunca** se sube (ver `.gitignore`).

## Las cinco preguntas

| | Tipo | Pregunta |
|---|---|---|
| P1 | Detalle | ¿Qué pedidos se entregaron el último mes con más de 10 min de retraso sobre la hora prometida? |
| P2 | Resumen | ¿Cuántas entregas hizo cada dron el último mes y cuántos ingresos generó? |
| P3 | Resumen | ¿Qué tramos (celdas de unos 500 m) acumulan más incidencias y más vuelo fuera del corredor autorizado? |
| P4 | Cruce | ¿Cómo varían el tiempo de entrega y la batería consumida según el tipo de envío y la distancia? |
| P5 | En segundos | ¿Hay ahora drones disponibles suficientes para los pedidos pendientes de cada base? |

Equipo: Isabel Alfonso Sánchez · Isabel Botana García · Hugo Encinas Domínguez · Guillermo García Comesaña · Pablo Vales-Villamarín Barcón
