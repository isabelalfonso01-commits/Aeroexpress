"""
AeroExpress · prototipo del lago de datos (Grupo 3, Bases de Datos y Big Data 2026-27).

Un solo comando, desde un lago vacío:   python run.py
  0. borra datos/ y lago/
  1. genera los datos de las fuentes con semilla fija (src/generar_datos.py)
  2. bronze -> silver -> gold con DuckDB (src/lago.py)
  3. responde a las cinco preguntas desde gold (src/preguntas.py)
"""
import argparse
import shutil
import sys
import time
from pathlib import Path

RAIZ = Path(__file__).resolve().parent
sys.path.insert(0, str(RAIZ / "src"))

import generar_datos  # noqa: E402
import preguntas  # noqa: E402
from lago import Lago, mb, tamano  # noqa: E402


def main():
    ap = argparse.ArgumentParser(description="Construye el lago de AeroExpress desde cero y responde a las cinco preguntas.")
    ap.add_argument("--semilla", type=int, default=42)
    ap.add_argument("--escala", type=float, default=1.0)
    args = ap.parse_args()
    datos, lago = RAIZ / "datos", RAIZ / "lago"
    t_total = time.perf_counter()

    print("[0] Lago vacío: se borran datos/ y lago/")
    for d in (datos, lago):
        shutil.rmtree(d, ignore_errors=True)

    print("\n[*] Generando las fuentes")
    t = time.perf_counter()
    generar_datos.main(["--semilla", str(args.semilla), "--escala", str(args.escala), "--salida", str(datos)])
    print(f"  ({time.perf_counter() - t:.1f} s; manifiesto en datos/manifiesto.json)")

    l = Lago(datos / "fuentes", lago)
    for paso in (l.ingesta_bronze, l.construir_silver, l.construir_gold, l.catalogo):
        t = time.perf_counter()
        paso()
        print(f"  ({time.perf_counter() - t:.1f} s)")

    preguntas.responder(lago / "gold")
    print(f"\nTamaño del lago: bronze {mb(tamano(lago / 'bronze'))} · silver {mb(tamano(lago / 'silver'))} · gold {mb(tamano(lago / 'gold'))}")
    print(f"Ejecución completa en {time.perf_counter() - t_total:.1f} s")


if __name__ == "__main__":
    main()
