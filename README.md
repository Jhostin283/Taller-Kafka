# Taller: Implementacion de flujo de eventos con Producer, Kafka Broker, Kafka Streams, ksqlDB y Consumer

## Descripcion General
Este taller simula una aplicacion bancaria que genera transacciones en tiempo real. Cada transaccion se envia como un evento a Apache Kafka, luego se procesa con Kafka Streams para calcular un puntaje de riesgo, se filtra con ksqlDB y, finalmente, un consumidor de Python muestra una alerta y registra una accion de bloqueo.

El objetivo principal es demostrar el funcionamiento de una arquitectura orientada a eventos para el analisis y deteccion de fraude al vuelo, integrando multiples tecnologias del ecosistema de Kafka.

## Flujo de Datos
El flujo implementado es el siguiente:
1. Producer (Python): Simula a los usuarios realizando compras. Genera transacciones y las envia al topic `transactions-raw`.
2. Kafka Broker: Recibe, almacena y distribuye los eventos entre todos los componentes.
3. Kafka Streams (Java/Spring Boot): Lee de `transactions-raw`, calcula el campo `fraud_score` aplicando reglas de negocio, y escribe el resultado en el topic `transactions-scored`.
4. ksqlDB: Ejecuta consultas continuas sobre `transactions-scored` y emite alertas al topic `fraud-alerts` unicamente cuando el `fraud_score >= 70`.
5. Consumer (Python): Lee del topic `fraud-alerts`, muestra la alerta en consola y envia una accion de bloqueo de tarjeta al topic final `card-actions`.

## Regla de Fraude
El modelo de deteccion de fraude se basa en un puntaje acumulativo para fines de demostracion:
- Monto mayor a 1500: suma 60 puntos.
- Tipo de transaccion igual a "transferencia": suma 30 puntos.
- Condicion de alerta: Se considera posible fraude si el puntaje total es mayor o igual a 70.

## Estructura del Proyecto
```text
Taller-Kafka-DeteccionFraude/
|-- docker-compose.yml          (Infraestructura: Kafka Broker, ksqlDB Server y CLI)
|-- ksql_queries.sql            (Consultas de streaming para ksqlDB)
|-- producer.py                 (Script en Python que simula las transacciones)
|-- consumer.py                 (Script en Python que lee alertas y emite bloqueos)
|-- requirements.txt            (Dependencias de Python: kafka-python)
`-- demo/                       (Microservicio Java con Spring Boot)
    |-- pom.xml                 (Dependencias de Maven: Spring Kafka, Kafka Streams)
    |-- src/main/resources/application.properties
    `-- src/main/java/com/example/demo/
        |-- DemoApplication.java
        `-- FraudStreamsConfig.java  (Logica de Kafka Streams y calculo de riesgo)
```

## Requisitos Previos
- Docker Desktop (para levantar Kafka y ksqlDB).
- Python 3 (para ejecutar el Producer y Consumer).
- Java JDK 17 y Maven Wrapper (para compilar y ejecutar el proyecto de Spring Boot).
