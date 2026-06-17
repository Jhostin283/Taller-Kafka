package com.example.demo;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;

import java.util.Map;

@Configuration
@EnableKafkaStreams
public class FraudStreamsConfig {

    private final ObjectMapper mapper = new ObjectMapper();

    @Bean
    public KStream<String, String> fraudScorerStream(StreamsBuilder builder) {

        KStream<String, String> transacciones = builder.stream(
                "transactions-raw",
                Consumed.with(Serdes.String(), Serdes.String())
        );

        KStream<String, String> transaccionesScored = transacciones.mapValues(valor -> {
            try {
                Map<String, Object> data = mapper.readValue(valor, Map.class);

                Number montoNumber = (Number) data.get("monto");
                int monto = montoNumber.intValue();

                String tipo = String.valueOf(data.get("tipo"));

                int score = 0;

                if (monto > 1500) {
                    score += 60;
                }

                if (tipo.equalsIgnoreCase("transferencia")) {
                    score += 30;
                }

                data.put("fraud_score", score);

                System.out.println("Procesado por Kafka Streams: " + data);

                return mapper.writeValueAsString(data);

            } catch (Exception e) {
                System.out.println("Error procesando evento: " + valor);
                e.printStackTrace();
                return valor;
            }
        });

        transaccionesScored.to(
                "transactions-scored",
                Produced.with(Serdes.String(), Serdes.String())
        );

        return transaccionesScored;
    }
}
