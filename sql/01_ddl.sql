-- =====================================================================================
-- AeroExpress · modelo operativo relacional (PostgreSQL 16 en Neon) · Grupo 3
-- Orden de ejecución en DBeaver: 01_ddl.sql -> datos/neon/02_datos.sql -> 03_consultas.sql
-- Horas en hora local peninsular (timestamp sin zona): toda la operación está en Vigo.
-- =====================================================================================
DROP TABLE IF EXISTS pago, entrega, pedido, tipo_servicio, dron, modelo_dron, base,
                     direccion, cliente, tipo_cliente CASCADE;

-- Catálogo de tipos de cliente (particular, restaurante, comercio, taller, industria)
CREATE TABLE tipo_cliente (
    tipo_cliente_id  SMALLINT     PRIMARY KEY,
    nombre           VARCHAR(30)  NOT NULL UNIQUE
);

CREATE TABLE cliente (
    cliente_id       INTEGER      PRIMARY KEY,
    tipo_cliente_id  SMALLINT     NOT NULL REFERENCES tipo_cliente (tipo_cliente_id),
    nombre           VARCHAR(120) NOT NULL,
    email            VARCHAR(120) NOT NULL UNIQUE CHECK (email LIKE '%_@_%._%'),
    telefono         VARCHAR(15),
    fecha_alta       DATE         NOT NULL
);

-- Direcciones de entrega: cada una pertenece a un cliente (un cliente puede tener varias)
CREATE TABLE direccion (
    direccion_id     INTEGER      PRIMARY KEY,
    cliente_id       INTEGER      NOT NULL REFERENCES cliente (cliente_id) ON DELETE CASCADE,
    calle            VARCHAR(150) NOT NULL,
    codigo_postal    CHAR(5)      NOT NULL CHECK (codigo_postal ~ '^[0-9]{5}$'),
    municipio        VARCHAR(60)  NOT NULL,
    lat              NUMERIC(9,6) NOT NULL CHECK (lat BETWEEN -90 AND 90),
    lon              NUMERIC(9,6) NOT NULL CHECK (lon BETWEEN -180 AND 180)
);

-- Bases desde las que despegan y en las que se recargan los drones
CREATE TABLE base (
    base_id          SMALLINT     PRIMARY KEY,
    nombre           VARCHAR(60)  NOT NULL UNIQUE,
    municipio        VARCHAR(60)  NOT NULL,
    lat              NUMERIC(9,6) NOT NULL,
    lon              NUMERIC(9,6) NOT NULL
);

-- Características técnicas por modelo (no se repiten en cada dron: 3FN)
CREATE TABLE modelo_dron (
    modelo_id        SMALLINT     PRIMARY KEY,
    nombre           VARCHAR(20)  NOT NULL UNIQUE,
    carga_max_kg     NUMERIC(4,1) NOT NULL CHECK (carga_max_kg > 0),
    autonomia_km     NUMERIC(5,1) NOT NULL CHECK (autonomia_km > 0),
    bateria_wh       INTEGER      NOT NULL CHECK (bateria_wh > 0)
);

CREATE TABLE dron (
    dron_id          VARCHAR(8)   PRIMARY KEY,                -- AX-001
    modelo_id        SMALLINT     NOT NULL REFERENCES modelo_dron (modelo_id),
    base_id          SMALLINT     NOT NULL REFERENCES base (base_id),
    matricula        VARCHAR(20)  NOT NULL UNIQUE,            -- registro de la AESA
    fecha_alta       DATE         NOT NULL,
    estado           VARCHAR(15)  NOT NULL DEFAULT 'operativo'
                     CHECK (estado IN ('operativo', 'mantenimiento', 'baja'))
);

-- Tipo de envío: fija el plazo comprometido y la tarifa vigente
CREATE TABLE tipo_servicio (
    tipo_servicio_id SMALLINT     PRIMARY KEY,
    nombre           VARCHAR(20)  NOT NULL UNIQUE,
    plazo_min        INTEGER      NOT NULL CHECK (plazo_min > 0),
    precio_base      NUMERIC(6,2) NOT NULL CHECK (precio_base >= 0),
    precio_km        NUMERIC(6,2) NOT NULL CHECK (precio_km >= 0)
);

-- Pedido. El cliente se obtiene a través de la dirección (no se repite: 3FN).
-- hora_prometida e importe se guardan porque son el compromiso firmado en ese momento:
-- si mañana cambia el plazo o la tarifa del servicio, los pedidos antiguos no deben cambiar.
CREATE TABLE pedido (
    pedido_id        INTEGER      PRIMARY KEY,
    direccion_id     INTEGER      NOT NULL REFERENCES direccion (direccion_id),
    base_id          SMALLINT     NOT NULL REFERENCES base (base_id),
    tipo_servicio_id SMALLINT     NOT NULL REFERENCES tipo_servicio (tipo_servicio_id),
    categoria        VARCHAR(15)  NOT NULL CHECK (categoria IN ('comida', 'recambio', 'compra', 'paquete')),
    peso_kg          NUMERIC(4,2) NOT NULL CHECK (peso_kg > 0 AND peso_kg <= 8),
    distancia_km     NUMERIC(5,2) NOT NULL CHECK (distancia_km > 0),   -- de la ruta autorizada
    importe          NUMERIC(8,2) NOT NULL CHECK (importe >= 0),
    fecha_solicitud  TIMESTAMP    NOT NULL,
    hora_prometida   TIMESTAMP    NOT NULL,
    estado           VARCHAR(12)  NOT NULL
                     CHECK (estado IN ('pendiente', 'en_reparto', 'entregado', 'cancelado', 'fallido')),
    CONSTRAINT promesa_posterior CHECK (hora_prometida > fecha_solicitud)
);

-- Entrega: el vuelo que sirve un pedido. entrega_id es la clave que enlaza con MongoDB y con el lago.
CREATE TABLE entrega (
    entrega_id       INTEGER      PRIMARY KEY,
    pedido_id        INTEGER      NOT NULL UNIQUE REFERENCES pedido (pedido_id),
    dron_id          VARCHAR(8)   NOT NULL REFERENCES dron (dron_id),
    hora_asignacion  TIMESTAMP    NOT NULL,
    hora_despegue    TIMESTAMP    NOT NULL,
    hora_entrega     TIMESTAMP,                       -- nula si aún vuela o si se abortó
    hora_regreso     TIMESTAMP,                       -- nula mientras no ha vuelto a la base
    estado           VARCHAR(12)  NOT NULL CHECK (estado IN ('en_vuelo', 'completada', 'abortada')),
    CONSTRAINT secuencia_horas CHECK (hora_despegue >= hora_asignacion
                                      AND (hora_entrega IS NULL OR hora_entrega >= hora_despegue)
                                      AND (hora_regreso IS NULL OR hora_regreso >= hora_despegue))
);

-- Pago: importe cobrado (puede diferir del pedido si hay reembolso parcial en el futuro)
CREATE TABLE pago (
    pago_id          INTEGER      PRIMARY KEY,
    pedido_id        INTEGER      NOT NULL UNIQUE REFERENCES pedido (pedido_id),
    metodo           VARCHAR(10)  NOT NULL CHECK (metodo IN ('tarjeta', 'bizum', 'factura')),
    importe          NUMERIC(8,2) NOT NULL CHECK (importe >= 0),
    fecha_pago       TIMESTAMP    NOT NULL,
    estado           VARCHAR(12)  NOT NULL CHECK (estado IN ('autorizado', 'cobrado', 'reembolsado'))
);

-- Índices para las consultas de las preguntas (las FK no se indexan solas en PostgreSQL)
CREATE INDEX ix_pedido_estado_fecha ON pedido (estado, fecha_solicitud);
CREATE INDEX ix_entrega_dron_despegue ON entrega (dron_id, hora_despegue);
CREATE INDEX ix_direccion_cliente ON direccion (cliente_id);
