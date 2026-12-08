// =====================================================================================
// AeroExpress · colección "vuelos" en MongoDB Atlas con validador $jsonSchema (mongosh)
// 1) En mongosh, conectado al clúster de Atlas:   use aeroexpress   y   load("mongo/01_coleccion_validador.js")
// 2) Cargar los datos:  mongoimport --uri "<URI de Atlas>" --db aeroexpress --collection vuelos
//                       --jsonArray --file datos/mongo/vuelos.json
//    (o en Compass: Add data > Import JSON > datos/mongo/vuelos.json)
// =====================================================================================
db.vuelos.drop();
db.createCollection("vuelos", {
  validationLevel: "strict",
  validationAction: "error",
  validator: {
    $jsonSchema: {
      bsonType: "object",
      title: "Vuelo de entrega de AeroExpress",
      required: ["entrega_id", "dron_id", "base_id", "inicio", "fin", "estado",
                 "ruta_autorizada", "distancia_km", "bateria", "telemetria", "incidencias"],
      properties: {
        entrega_id:   { bsonType: "number", minimum: 1, description: "clave que enlaza con entrega.entrega_id en PostgreSQL" },
        dron_id:      { bsonType: "string", pattern: "^AX-[0-9]{3}$" },
        base_id:      { bsonType: "number", minimum: 1 },
        inicio:       { bsonType: "date" },
        fin:          { bsonType: "date" },
        estado:       { enum: ["completado", "abortado"] },
        ruta_autorizada: {
          bsonType: "object", required: ["type", "coordinates"],
          properties: {
            type:        { enum: ["LineString"] },
            coordinates: { bsonType: "array", minItems: 2,
                           items: { bsonType: "array", minItems: 2, maxItems: 2, items: { bsonType: "number" } } }
          }
        },
        corredor_m:   { bsonType: "number", minimum: 10, maximum: 500 },
        distancia_km: { bsonType: "number", minimum: 0, exclusiveMinimum: true, maximum: 30 },
        bateria: {
          bsonType: "object", required: ["inicio", "fin"],
          properties: { inicio: { bsonType: "number", minimum: 0, maximum: 100 },
                        fin:    { bsonType: "number", minimum: 0, maximum: 100 } }
        },
        clima: {                                   // opcional: algunos vuelos no lo traen
          bsonType: "object",
          properties: { viento_kmh: { bsonType: "number", minimum: 0 }, temperatura_c: { bsonType: "number" } }
        },
        telemetria: {                              // embebida: muestreo de 10 s, acotado (< 400 puntos)
          bsonType: "array", maxItems: 2000,
          items: { bsonType: "object", required: ["t", "lat", "lon", "bat"],
                   properties: { t: { bsonType: "date" }, lat: { bsonType: "number" }, lon: { bsonType: "number" },
                                 alt_m: { bsonType: "number" }, vel_kmh: { bsonType: "number" },
                                 bat: { bsonType: "number", minimum: 0, maximum: 100 } } }
        },
        incidencias: {                             // embebidas: pocas por vuelo y con campos variables
          bsonType: "array",
          items: { bsonType: "object", required: ["tipo", "t", "gravedad"],
                   properties: { tipo: { enum: ["desvio_corredor", "viento_fuerte", "obstaculo", "perdida_gps",
                                                "bateria_baja", "aterrizaje_emergencia"] },
                                 t: { bsonType: "date" }, gravedad: { bsonType: "number", minimum: 1, maximum: 3 } } }
        }
      }
    }
  }
});

// Prueba del validador: este documento debe ser RECHAZADO (estado no permitido y sin telemetría)
try {
  db.vuelos.insertOne({ entrega_id: 1, dron_id: "AX-001", base_id: 1, inicio: new Date(), fin: new Date(),
                        estado: "perdido", distancia_km: 3.2, bateria: { inicio: 98.0, fin: 70.0 }, incidencias: [] });
} catch (e) {
  print("Rechazado por el validador, como se esperaba: " + e.errInfo.details.schemaRulesNotSatisfied.map(r => r.operatorName).join(", "));
}
