SET 'auto.offset.reset' = 'earliest';

DROP STREAM IF EXISTS fraud_alerts DELETE TOPIC;
DROP STREAM IF EXISTS transactions_scored DELETE TOPIC;
DROP STREAM IF EXISTS transactions_raw DELETE TOPIC;

CREATE STREAM transactions_raw (
    usuario VARCHAR,
    monto INT,
    tipo VARCHAR,
    tarjeta VARCHAR
) WITH (
    KAFKA_TOPIC = 'transactions-raw',
    VALUE_FORMAT = 'JSON',
    PARTITIONS = 1
);

CREATE STREAM transactions_scored (
    usuario VARCHAR,
    monto INT,
    tipo VARCHAR,
    tarjeta VARCHAR,
    fraud_score INT
) WITH (
    KAFKA_TOPIC = 'transactions-scored',
    VALUE_FORMAT = 'JSON',
    PARTITIONS = 1
);

CREATE STREAM fraud_alerts
WITH (
    KAFKA_TOPIC = 'fraud-alerts',
    VALUE_FORMAT = 'JSON',
    PARTITIONS = 1
) AS
SELECT
    usuario,
    monto,
    tipo,
    tarjeta,
    fraud_score,
    'Posible fraude detectado' AS mensaje
FROM transactions_scored
WHERE fraud_score >= 70
EMIT CHANGES;
