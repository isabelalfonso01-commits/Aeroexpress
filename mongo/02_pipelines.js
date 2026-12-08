// =====================================================================================
// AeroExpress · pipelines de agregación sobre "vuelos" (mongosh, base aeroexpress)
// =====================================================================================
const ini = ISODate("2026-11-01T00:00:00Z"), fin = ISODate("2026-12-01T00:00:00Z");

// -------------------------------------------------------------------------------------
// Pipeline 1 · P3: tramos (celdas de unos 500 m) con más incidencias en noviembre y su tipo principal.
// $match por tipo de incidencia (usa el índice multiclave de 03_indice_explain.js) -> $unwind ->
// celda calculada con $floor -> $group -> $sort -> $limit
// -------------------------------------------------------------------------------------
const tipos = ["desvio_corredor", "viento_fuerte", "obstaculo", "perdida_gps", "bateria_baja", "aterrizaje_emergencia"];
const p1 = [
  { $match: { "incidencias.tipo": { $in: tipos }, inicio: { $gte: ini, $lt: fin } } },
  { $unwind: "$incidencias" },
  { $set: { celda: { lat: { $round: [{ $multiply: [{ $add: [{ $floor: { $divide: ["$incidencias.lat", 0.0045] } }, 0.5] }, 0.0045] }, 4] },
                     lon: { $round: [{ $multiply: [{ $add: [{ $floor: { $divide: ["$incidencias.lon", 0.006] } }, 0.5] }, 0.006] }, 4] } } } },
  { $group: { _id: { celda: "$celda", tipo: "$incidencias.tipo" }, n: { $sum: 1 },
              drones: { $addToSet: "$dron_id" }, gravedad_media: { $avg: "$incidencias.gravedad" } } },
  { $sort: { n: -1 } },
  { $group: { _id: "$_id.celda", incidencias: { $sum: "$n" },
              tipo_principal: { $first: "$_id.tipo" },
              por_tipo: { $push: { tipo: "$_id.tipo", n: "$n" } } } },
  { $sort: { incidencias: -1 } },
  { $limit: 10 },
  { $project: { _id: 0, lat: "$_id.lat", lon: "$_id.lon", incidencias: 1, tipo_principal: 1, por_tipo: 1 } }
];
print("P3 · tramos con más incidencias (noviembre de 2026)");
printjson(db.vuelos.aggregate(p1).toArray());

// -------------------------------------------------------------------------------------
// Pipeline 2 · P4 (parte de MongoDB): batería consumida y viento por tramo de distancia.
// $bucket por distancia; el tiempo de entrega lo pone PostgreSQL y el cruce se hace en el lago.
// -------------------------------------------------------------------------------------
const p2 = [
  { $match: { estado: "completado", inicio: { $gte: ini, $lt: fin } } },
  { $set: { consumo: { $subtract: ["$bateria.inicio", "$bateria.fin"] } } },
  { $bucket: { groupBy: "$distancia_km", boundaries: [0, 3, 6, 30], default: "otros",
               output: { vuelos: { $sum: 1 },
                         bateria_media_pct: { $avg: "$consumo" },
                         bateria_max_pct: { $max: "$consumo" },
                         viento_medio_kmh: { $avg: "$clima.viento_kmh" },
                         con_incidencias: { $sum: { $cond: [{ $gt: [{ $size: "$incidencias" }, 0] }, 1, 0] } } } } },
  { $project: { _id: 0, tramo_km: "$_id", vuelos: 1, con_incidencias: 1,
                bateria_media_pct: { $round: ["$bateria_media_pct", 1] }, bateria_max_pct: { $round: ["$bateria_max_pct", 1] },
                viento_medio_kmh: { $round: ["$viento_medio_kmh", 1] } } }
];
print("P4 · batería consumida por tramo de distancia");
printjson(db.vuelos.aggregate(p2).toArray());
