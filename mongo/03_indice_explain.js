// =====================================================================================
// AeroExpress · índices justificados con explain (mongosh, base aeroexpress)
// Hacer captura de las dos salidas: ANTES (COLLSCAN) y DESPUÉS (IXSCAN).
// =====================================================================================
const ini = ISODate("2026-11-01T00:00:00Z"), fin = ISODate("2026-12-01T00:00:00Z");
const filtro = { "incidencias.tipo": { $in: ["viento_fuerte", "obstaculo"] }, inicio: { $gte: ini, $lt: fin } };

function resumen(etiqueta, e) {
  const s = e.executionStats;
  const etapa = JSON.stringify(e.queryPlanner.winningPlan).match(/"stage":"(IXSCAN|COLLSCAN)"/)[1];
  print(`${etiqueta}: etapa=${etapa} · documentos examinados=${s.totalDocsExamined} · claves examinadas=${s.totalKeysExamined} · devueltos=${s.nReturned} · ${s.executionTimeMillis} ms`);
}

// 1) Sin índice: la consulta del pipeline 1 recorre toda la colección
db.vuelos.dropIndexes();
resumen("ANTES  ", db.vuelos.find(filtro).explain("executionStats"));

// 2) Índice multiclave sobre el tipo de incidencia + fecha de inicio.
//    Solo ~3 % de los vuelos tienen incidencias: el índice descarta el 97 % sin leer los documentos,
//    que son los más pesados de la colección (llevan la telemetría embebida).
db.vuelos.createIndex({ "incidencias.tipo": 1, inicio: 1 }, { name: "ix_incidencia_tipo_inicio" });
resumen("DESPUÉS", db.vuelos.find(filtro).explain("executionStats"));

// 3) Índice único por entrega_id: es la clave del cruce con PostgreSQL ("¿qué pasó en el vuelo del
//    pedido retrasado X?") y garantiza que no se carga dos veces el mismo vuelo.
db.vuelos.createIndex({ entrega_id: 1 }, { unique: true, name: "ux_entrega_id" });
resumen("POR ENTREGA", db.vuelos.find({ entrega_id: 4619 }).explain("executionStats"));
printjson(db.vuelos.getIndexes().map(i => i.name));
