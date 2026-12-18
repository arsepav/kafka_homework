package ru.cu;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.processor.StateRestoreListener;
import org.apache.kafka.streams.processor.api.ContextualFixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.kafka.streams.state.Stores;
import org.apache.kafka.streams.state.WindowStore;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

/**
 * Сервис переводов между счетами на Kafka Streams.
 * <p/>
 * Параметры передаются переменными окружения (их задаёт сервис streams в compose.yaml):
 *   BOOTSTRAP      адреса брокеров
 *   INPUT_TOPIC    входной топик, по умолчанию transfers
 *   OUTPUT_PREFIX  префикс выходных топиков: <префикс>.ledger, <префикс>.balances, <префикс>.duplicates
 *   GUARANTEE      at_least_once или exactly_once
 * <p/>
 * Сборка: mvn package, результат – target/transfers-streams.jar.
 */
public class TransferStreamsApp {

    record Config(String bootstrap, String inputTopic, String outputPrefix, String guarantee) {

        static Config fromEnv() {
            return new Config(
                env("BOOTSTRAP", "kafka-1:9092,kafka-2:9092,kafka-3:9092"),
                env("INPUT_TOPIC", "transfers"),
                env("OUTPUT_PREFIX", null),
                env("GUARANTEE", "exactly_once")
            );
        }

        String ledgerTopic() { return outputPrefix + ".ledger"; }
        String balancesTopic() { return outputPrefix + ".balances"; }
        String duplicatesTopic() { return outputPrefix + ".duplicates"; }

        private static String env(String name, String defaultValue) {
            String value = System.getenv(name);
            if (value == null || value.isBlank()) {
                if (defaultValue == null) {
                    throw new IllegalArgumentException("Не задана переменная окружения " + name);
                }
                return defaultValue;
            }
            return value;
        }
    }

    public static void main(String[] args) throws InterruptedException {
        Config config = Config.fromEnv();
        System.out.println("Запуск: " + config);

        Topology topology = buildTopology(config);
        System.out.println(topology.describe());
        KafkaStreams streams = new KafkaStreams(topology, streamsProperties(config));
        streams.setStateListener((newState, oldState) ->
                System.out.println("Состояние приложения: " + oldState + " -> " + newState));
        streams.setGlobalStateRestoreListener(new StateRestoreListener() {
            @Override
            public void onRestoreStart(TopicPartition partition, String store, long startOffset, long endOffset) {
                System.out.printf("Восстановление %s из %s: оффсеты %d..%d%n", store, partition, startOffset, endOffset);
            }

            @Override
            public void onBatchRestored(TopicPartition partition, String store, long batchEndOffset, long numRestored) {
            }

            @Override
            public void onRestoreEnd(TopicPartition partition, String store, long totalRestored) {
                System.out.printf("Восстановление %s из %s завершено: %d записей%n", store, partition, totalRestored);
            }
        });

        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            streams.close(Duration.ofSeconds(30));
            stopped.countDown();
        }));
        streams.start();
        stopped.await();
    }

    static Properties streamsProperties(Config config) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "transfers-" + config.outputPrefix());
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrap());
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, switch (config.guarantee()) {
            case "exactly_once" -> StreamsConfig.EXACTLY_ONCE_V2;
            case "at_least_once" -> StreamsConfig.AT_LEAST_ONCE;
            default -> throw new IllegalArgumentException(config.guarantee());
        });
        props.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 3);
        props.put(StreamsConfig.topicPrefix("min.insync.replicas"), "2");
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 2000);
        props.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0L);
        props.put(StreamsConfig.consumerPrefix("session.timeout.ms"), 10000);
        return props;
    }

    private static final Duration TTL = Duration.ofMinutes(1);
    record Checked(String value, boolean duplicate) {}

    static class Deduplicate extends ContextualFixedKeyProcessor<String, String, Checked> {
        private WindowStore<String, Boolean> seen;

        @Override
        public void init(FixedKeyProcessorContext<String, Checked> context) {
            super.init(context);
            seen = context.getStateStore("seen");
        }

        @Override
        public void process(FixedKeyRecord<String, String> record) {
            long ts = record.timestamp();
            boolean duplicate;
            try (var it = seen.fetch(record.key(), Math.max(0, ts - TTL.toMillis()), ts)) {
                duplicate = it.hasNext();
            }
            if (!duplicate) seen.put(record.key(), true, ts);
            context().forward(record.withValue(new Checked(record.value(), duplicate)));
        }
    }

    static Topology buildTopology(Config config) {
        StreamsBuilder builder = new StreamsBuilder();
        builder.addStateStore(Stores.windowStoreBuilder(
                Stores.persistentWindowStore("seen", TTL.plusSeconds(5), TTL, false),
                Serdes.String(), Serdes.Boolean()));

        var checked = builder.<String, String>stream(config.inputTopic())
                .processValues(Deduplicate::new, "seen");
        checked.filter((id, tx) -> tx.duplicate())
                .mapValues(Checked::value)
                .to(config.duplicatesTopic());
        checked.filterNot((id, tx) -> tx.duplicate())
                .flatMap((id, tx) -> {
                    String[] fields = tx.value().split(" ");
                    return List.of(KeyValue.pair(fields[0], id + " -" + fields[2]),
                                   KeyValue.pair(fields[1], id + " +" + fields[2]));
                })
                .to(config.ledgerTopic());

        // В ledger ключом уже служит счёт. Каждую проводку учитывает одна задача.
        builder.<String, String>stream(config.ledgerTopic())
                .mapValues(line -> Long.parseLong(line.substring(line.indexOf(' ') + 1)))
                .groupByKey(Grouped.with(Serdes.String(), Serdes.Long()))
                .reduce(Long::sum, Materialized.as("balances"))
                .toStream()
                .mapValues(value -> value.toString())
                .to(config.balancesTopic());
        return builder.build();
    }
}
