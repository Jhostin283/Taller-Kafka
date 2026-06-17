from kafka import KafkaProducer
import json
import random
import time

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda data: json.dumps(data).encode("utf-8")
)

usuarios = ["Ana", "Luis", "Carlos", "Miriam", "Tevis"]
tipos = ["compra", "retiro", "transferencia"]
tarjetas = ["TARJETA-001", "TARJETA-002", "TARJETA-003"]

while True:
    transaccion = {
        "usuario": random.choice(usuarios),
        "monto": random.randint(100, 3000),
        "tipo": random.choice(tipos),
        "tarjeta": random.choice(tarjetas)
    }

    producer.send("transactions-raw", transaccion)
    producer.flush()

    print("Transacción enviada:", transaccion)

    time.sleep(2)
