
CREATE SCHEMA IF NOT EXISTS analytics;
-- schema es la organizacion de la db, como si tuviera carpetas, del esquema anaytics. la tabla stock_events

CREATE TABLE IF NOT EXISTS analytics.stock_events (
    shard_id          VARCHAR(64) NOT NULL,
    sequence_number   VARCHAR(128) NOT NULL,
    symbol            VARCHAR(16) NOT NULL,
    price             NUMERIC(18, 4) NOT NULL,
    event_timestamp   TIMESTAMPTZ NOT NULL,
    arrival_timestamp TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (shard_id, sequence_number), -- fiajate la clave primaria es dos numeros asi se evita insertar dos veces el mismo put

    CONSTRAINT positive_price CHECK (price > 0)
);
-- el index permite recorrer hacia los datos especificos sin necesidad de recorrer toda la tabla
-- despues haces por ej y es mas rapido
-- SELECT *
-- FROM analytics.stock_events
-- WHERE symbol = 'AAPL'
-- ORDER BY event_timestamp;
CREATE INDEX IF NOT EXISTS idx_stock_events_symbol_timestamp
    ON analytics.stock_events (symbol, event_timestamp);

CREATE INDEX IF NOT EXISTS idx_stock_events_arrival
    ON analytics.stock_events (arrival_timestamp);
