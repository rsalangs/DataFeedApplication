package com.seagate.fis.zipExtractor.util;

import com.seagate.fis.zipExtractor.config.AppConfig;
import com.seagate.fis.zipExtractor.registry.ServiceRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.net.UnknownHostException;
import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

/**
 * Inspects record offsets, keys, and values for a specified Kafka topic.
 *
 * <p>The command-line utility uses the configured producer cluster
 * and disables automatic offset commits.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class KafkaOffsetViewer {
    public static void main(String[] args) throws UnknownHostException {
        String topic = args[0]; // Replace with your topic name
        ServiceRegistry.init(new AppConfig("config.properties"));
        String bootstrapServers = ServiceRegistry.getKafkaProducerBootstrapServers(); // Replace with your Kafka bootstrap servers
        String groupId = "offset-viewer-group";

        // Configure the Kafka consumer
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
//        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, props.getProperty("kafka.client.id"));
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(topic));

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                for (ConsumerRecord<String, String> record : records) {
                    System.out.printf("Offset: %d, Key: %s, Value: %s%n",
                            record.offset(), record.key(), record.value());
                }
            }
        }
    }
}
