package rnms.home;

import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.json.JsonDeserializationSchema;
import org.apache.flink.formats.json.JsonSerializationSchema;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import java.io.IOException;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;

import java.time.LocalDateTime;
import java.time.ZoneOffset;

public final class Common {

    private static final DateTimeFormatter HMS =
            DateTimeFormatter.ofPattern("HH:mm:ss.SSS").withZone(ZoneId.systemDefault());

    private Common() {}

    public static String bootstrap(String[] args) {
        for (int i = 0; i < args.length - 1; i++) {
            if (args[i].equals("--bootstrap")) return args[i + 1];
        }
        return "localhost:9092";
    }

    public static long longArg(String[] args, String name, long dflt) {
        for (int i = 0; i < args.length - 1; i++) {
            if (args[i].equals(name)) return Long.parseLong(args[i + 1]);
        }
        return dflt;
    }

    public static KafkaSource<TaxiEvent> taxiSource(String bootstrap, String groupId) {
        return KafkaSource.<TaxiEvent>builder()
                .setBootstrapServers(bootstrap)
                .setTopics("rides")
                .setGroupId(groupId)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setDeserializer(new TaxiDeserializer())
                .build();
    }

    public static KafkaSink<String> stringSink(String bootstrap, String topic) {
        return KafkaSink.<String>builder()
                .setBootstrapServers(bootstrap)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(topic)
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .build();
    }

    public static KafkaSink<TaxiEvent> taxiEventSink(String bootstrap, String topic) {
        return KafkaSink.<TaxiEvent>builder()
                .setBootstrapServers(bootstrap)
                .setRecordSerializer(KafkaRecordSerializationSchema.<TaxiEvent>builder()
                        .setTopic(topic)
                        .setValueSerializationSchema(new JsonSerializationSchema<TaxiEvent>())
                        .build())
                .build();
    }

    public static String time(long epochMillis) {
        return HMS.format(Instant.ofEpochMilli(epochMillis));
    }

    static class TaxiDeserializer implements KafkaRecordDeserializationSchema<TaxiEvent> {
        private final JsonDeserializationSchema<TaxiEvent> json = new JsonDeserializationSchema<>(TaxiEvent.class);

        @Override
        public void open(DeserializationSchema.InitializationContext context) throws Exception {
            json.open(context);
        }

        @Override
        public void deserialize(ConsumerRecord<byte[], byte[]> record,Collector<TaxiEvent> out) throws IOException {
            TaxiEvent e = json.deserialize(record.value());

            e.timestamp = LocalDateTime.parse(e.tpep_pickup_datetime).toInstant(ZoneOffset.UTC).toEpochMilli();
            e.arrivalTime = System.currentTimeMillis();
            out.collect(e);
        }

        @Override
        public TypeInformation<TaxiEvent> getProducedType() {
            return json.getProducedType();
        }
    }
}

