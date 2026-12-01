import com.seagate.fis.zipExtractor.config.AppConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.*;

/**
 * Exercises chunked Kafka delivery with a sample text message.
 *
 * <p>Publishes indexed chunks under one key and checks how many matching
 * records arrive on the test topic within the polling deadline.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class KafkaChunkedTest {

    private static final String TOPIC = "chunked-topic";
    private static String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final int CHUNK_SIZE = 10; // bytes

    public static void main(String[] args) {
        String message = "This is a long message that needs to be chunked into smaller parts.";
        String key = "message-001";

        AppConfig config = new AppConfig("config.properties");
        BOOTSTRAP_SERVERS = config.get("kafka.bootstrap.servers");

        List<String> chunks = chunkMessage(message, CHUNK_SIZE);
        sendChunks(chunks, key);

        consumeChunks(key, chunks.size());
    }

    private static List<String> chunkMessage(String message, int chunkSize) {
        List<String> chunks = new ArrayList<>();
        int totalChunks = (int) Math.ceil((double) message.length() / chunkSize);
        for (int i = 0; i < totalChunks; i++) {
            int start = i * chunkSize;
            int end = Math.min(start + chunkSize, message.length());
            String chunk = message.substring(start, end);
            String payload = String.format("%d/%d:%s", i, totalChunks, chunk); // index/total:chunk
            chunks.add(payload);
        }
        return chunks;
    }

    /*
    private static void sendChunks(List<String> chunks, String key) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < chunks.size(); i++) {
                final int chunkIndex = i; // Declare a final copy of i
                String payload = chunks.get(i);
                ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, key, payload);
                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        System.err.println("Send failed: " + exception.getMessage());
                    } else {
                        System.out.printf("Sent chunk %d to partition %d at offset %d%n",
                                i, metadata.partition(), metadata.offset());
                    }
                });
            }
            producer.flush();
        }
    }*/
    private static void sendChunks(List<String> chunks, String key) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < chunks.size(); i++) {
                final int chunkIndex = i; // Declare a final copy of i
                String payload = chunks.get(i);
                ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, key, payload);
                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        System.err.println("Send failed: " + exception.getMessage());
                    } else {
                        System.out.printf("Sent chunk %d to partition %d at offset %d%n",
                                chunkIndex, metadata.partition(), metadata.offset());
                    }
                });
            }
            producer.flush();
        }
    }
    private static void consumeChunks(String key, int expectedChunks) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "chunked-consumer-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(TOPIC));

            List<String> receivedChunks = new ArrayList<>();
            long startTime = System.currentTimeMillis();

            while (receivedChunks.size() < expectedChunks && System.currentTimeMillis() - startTime < 10000) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> record : records) {
                    if (record.key().equals(key)) {
                        System.out.printf("Received chunk: %s%n", record.value());
                        receivedChunks.add(record.value());
                    }
                }
            }

            System.out.println("\n✅ Chunk Verification:");
            if (receivedChunks.size() == expectedChunks) {
                System.out.println("All chunks received.");
            } else {
                System.out.printf("Missing chunks: expected %d, got %d%n", expectedChunks, receivedChunks.size());
            }
        }
    }
}
