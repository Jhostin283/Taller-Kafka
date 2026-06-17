from kafka import KafkaConsumer, KafkaProducer
import json

consumer = KafkaConsumer(
    "fraud-alerts",
    bootstrap_servers="localhost:9092",
    value_deserializer=lambda data: json.loads(data.decode("utf-8")) if data else None,
    auto_offset_reset="earliest",
    group_id="grupo-alertas"
)

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda data: json.dumps(data).encode("utf-8")
)

print("Esperando alertas de fraude...")

for mensaje in consumer:
    alerta = mensaje.value

    if alerta is None:
        continue

    usuario = alerta.get("USUARIO") or alerta.get("usuario")
    monto = alerta.get("MONTO") or alerta.get("monto")
    tipo = alerta.get("TIPO") or alerta.get("tipo")
    tarjeta = alerta.get("TARJETA") or alerta.get("tarjeta")
    fraud_score = alerta.get("FRAUD_SCORE") or alerta.get("fraud_score")
    mensaje_alerta = alerta.get("MENSAJE") or alerta.get("mensaje")

    print("\nALERTA DE FRAUDE")
    print("Usuario:", usuario)
    print("Monto:", monto)
    print("Tipo:", tipo)
    print("Tarjeta:", tarjeta)
    print("Score:", fraud_score)
    print("Mensaje:", mensaje_alerta)
    print("Acción: bloquear tarjeta")
    print("-----------------------------")

    accion = {
        "usuario": usuario,
        "accion": "BLOQUEAR_TARJETA",
        "motivo": "Actividad sospechosa detectada por Kafka Streams y ksqlDB"
    }

    producer.send("card-actions", accion)
    producer.flush()

    print("Acción enviada al topic card-actions")
