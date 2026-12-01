import com.seagate.fis.zipExtractor.config.AppConfig;
import com.seagate.fis.zipExtractor.kafka.KafkaChunkConsumer;
import com.seagate.fis.zipExtractor.registry.ServiceRegistry;
import org.json.JSONObject;

import java.io.FileOutputStream;
import java.net.UnknownHostException;
import java.util.Base64;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.util.Collections;
import java.util.Properties;

/**
 * Reads Kafka records and writes their ZIP payloads to local files.
 *
 * <p>When started, it decodes single-record payloads directly and delegates
 * chunked payloads to the chunk consumer for reassembly.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class TestHarness {
    // KafkaChunkConsumer instance to handle chunked messages.
    private final KafkaChunkConsumer chunkConsumer = new KafkaChunkConsumer();

    // KafkaConsumer instance to consume messages from the Kafka topic.
    private final KafkaConsumer<String, String> consumer;

    /**
     * Constructor to initialize the Kafka consumer with the given configuration.
     *
     * @param bootstrapServers The Kafka bootstrap server address.
     * @param groupId The consumer group ID.
     * @param topic The Kafka topic to subscribe to.
     */
    public TestHarness(String bootstrapServers, String groupId, String topic) {

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers); // Kafka server address.
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId); // Consumer group ID.
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer"); // Key deserializer.
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer"); // Value deserializer.
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"); // Start consuming from the earliest offset.
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true"); // Enable auto-commit of offsets.

        this.consumer = new KafkaConsumer<>(props); // Create KafkaConsumer instance.
        this.consumer.subscribe(Collections.singletonList(topic)); // Subscribe to the specified topic.
    }

    /**
     * Starts the Kafka consumer to continuously poll messages from the topic.
     * Processes each message based on its type (single or chunked).
     */
    public void start() {
        try {
            while (true) {
                // Poll messages from the Kafka topic.
                ConsumerRecords<String, String> records = consumer.poll(java.time.Duration.ofMillis(100));
                for (ConsumerRecord<String, String> record : records) {
                    processMessage(record.value()); // Process each message.
                }
            }
        } finally {
            consumer.close(); // Close the consumer when done.
        }
    }

    /**
     * Processes a single message. Determines if the message is chunked or single.
     *
     * @param messageJson The message in JSON format.
     */
    private void processMessage(String messageJson) {
        try {
            JSONObject message = new JSONObject(messageJson); // Parse the message as JSON.
            if (message.has("CHUNK_INDEX") && message.has("TOTAL_CHUNKS")) {
                // If the message is chunked, delegate to KafkaChunkConsumer.
                chunkConsumer.handleChunk(messageJson);
            } else {
                // If the message is single, decode and save it as a file.
                String base64Data = message.getString("PARAMETRIC_BASE64_DATA");
                byte[] zipBytes = Base64.getDecoder().decode(base64Data);
                writeToFile(zipBytes, "output_single.zip");
            }
        } catch (Exception e) {
            System.err.println("Error processing message: " + e.getMessage()); // Log errors.
        }
    }

    /**
     * Writes the given byte data to a file.
     *
     * @param data The byte array to write.
     * @param fileName The name of the output file.
     */
    private void writeToFile(byte[] data, String fileName) {
        try (FileOutputStream fos = new FileOutputStream(fileName)) {
            fos.write(data); // Write data to the file.
        } catch (Exception e) {
            System.err.println("Error writing to file: " + e.getMessage()); // Log errors.
        }
    }

    /**
     * The main method to initialize and start the TestHarness.
     *
     * @param args Command-line arguments (not used).
     */
    public static void main(String[] args) throws UnknownHostException {
        // Load application configuration from a properties file.
        AppConfig config = new AppConfig("config.properties");

        // Initialize registries (loads necessary data from the database).
        config.initializeRegistries();

        // Initialize the ServiceRegistry with the loaded configuration.
        ServiceRegistry.init(config);

        // Retrieve Kafka bootstrap servers from the ServiceRegistry.
        String bootstrapServers = ServiceRegistry.getBootstrapServers();
        String groupId = "test-consumer-group-a"; // Consumer group ID.
        String topic = "STX_DRV_DFA_P282_BODE_GAIN_PHASE_TOPIC"; // Kafka topic name.
    }
}
