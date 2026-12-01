package com.seagate.fis.zipExtractor.factory;

import com.seagate.fis.zipExtractor.config.AppConfig;
import com.seagate.fis.zipExtractor.kafka.KafkaMessagePublisher;
import com.seagate.fis.zipExtractor.logging.LoggerProvider;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.slf4j.Logger;

import java.net.UnknownHostException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Properties;


/**
 * Creates the Kafka publisher and exposes configured input and output settings.
 *
 * <p>The service registry uses this factory to configure the target-cluster
 * producer, including request sizing, batching, and optional transactions.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class ServiceFactory {
    private static final Logger logger = LoggerProvider.getLogger(ServiceFactory.class);
    private final AppConfig config;

    public ServiceFactory(AppConfig config) {
        this.config = config;
    }

    public KafkaMessagePublisher createKafkaPublisher() throws UnknownHostException {
        Properties props = new Properties();

        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, this.getKafkaProducerBootstrapServers());

        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");

        String maxRequestSize = String.valueOf(this.getKafkaProducerMaxRequestSize());
        props.put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, maxRequestSize);
        props.put("max.message.bytes", maxRequestSize);
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, this.getKafkaProducerBufferMemory());

        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 2147483647);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, this.getKafkaProducerMaxInFlightRequests());
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, this.getKafkaProducerCompressionType());
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, this.getKafkaProducerDeliveryTimeoutMs());
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, this.getKafkaProducerRequestTimeoutMs());
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, this.getKafkaProducerMaxBlockMs());

        if (isProducerConfigTransactionEnabled())
          props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, getTransactionalId());

        // Set batching configurations
        props.put(ProducerConfig.LINGER_MS_CONFIG, this.getKafkaLingerMs());
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, this.getKafkaBatchSize());

        logger.info("KafkaPublisher created with bootstrap.servers={}", props.get("bootstrap.servers"));
        return new KafkaMessagePublisher(props);
    }

    public Path getZipInputDir() {
        return Paths.get(config.get("zip.input.dir"));
    }

    public Path getCsvOutputDir() {
        return Paths.get(config.get("csv.output.dir"));
    }

    // Kafka topic settings Gotten from AppConfig class
//    public String getKafkaPubTopicPrefix() {
//        return get("kafka.topic.pub.prefix");
//    }
//    public String getKafkaPubTopicSuffix() {
//        return get("kafka.topic.pub.suffix");
//    }
//    public String getKafkaConsumeTopic() { return get("kafka.consume.topic"); }

    public String getKafkaConsumeTopic() {
        return config.getKafkaConsumeTopic();
    }

    public String getKafkaPubTopicPrefix() { return config.getKafkaPubTopicPrefix(); }
    public String getKafkaPubTopicSuffix() {
        return config.getKafkaPubTopicSuffix();
    }

    public boolean isKafkaMode() { return config.isKafkaMode(); }

    public boolean isCsvMode() {
        return config.isCsvMode();
    }

    public boolean isCsvEnabled() {
        return config.isCsvEnabled();
    }

    public boolean isOrcEnabled() {
        return config.isOrcEnabled();
    }

    public boolean isCsvGzipEnabled() {
        return config.isCsvGzipEnabled();
    }

    public String getKafkaFileNotFoundTopic() {
        return config.getKafkaFileNotFoundTopic();
    }
    public String getKafkaDfaExceptionTopic() {
        return config.getKafkaDfaExceptionTopic();
    }
    public int getMaxZipFileSize(){ return config.getMaxZipFileSize();
    }

    public String getTransactionalId() throws UnknownHostException {
        String hostname = java.net.InetAddress.getLocalHost().getHostName();
        String processId = java.lang.management.ManagementFactory.getRuntimeMXBean().getName().split("@")[0];
        return "zip-extractor-producer-" + hostname + "-" + processId;
    }

    public long getKafkaProducerMaxRequestSize() {
        return config.getKafkaProducerMaxRequestSize();
    }
    public long getMaxChunkSize() { return config.getMaxChunkSize(); }

    public String getKafkaBootstrapServers() {
        return config.getKafkaBootstrapServers();
    }

    public String getKafkaProducerBootstrapServers()  {
        return config.getKafkaProducerBootstrapServers();
    }

    public String getUnloadAlwaysSupplementListPath() {
        return config.getUnloadAlwaysSupplementListPath();
    }

    public String getPathPrefix() { return config.getPathPrefix(); }

    public int getKafkaLingerMs() { return config.getKafkaLingerMs(); }
    public int getKafkaBatchSize() { return config.getKafkaBatchSize(); }
    public long getKafkaProducerBufferMemory() { return config.getKafkaProducerBufferMemory(); }
    public int getKafkaProducerMaxInFlightRequests() { return config.getKafkaProducerMaxInFlightRequests(); }
    public String getKafkaProducerCompressionType() { return config.getKafkaProducerCompressionType(); }
    public int getKafkaProducerDeliveryTimeoutMs() { return config.getKafkaProducerDeliveryTimeoutMs(); }
    public int getKafkaProducerRequestTimeoutMs() { return config.getKafkaProducerRequestTimeoutMs(); }
    public int getKafkaProducerMaxBlockMs() { return config.getKafkaProducerMaxBlockMs(); }

    public boolean isProducerConfigTransactionEnabled() { return config.isProducerConfigTransactionEnabled(); }

    public String getKafkaProducerId() {
        return config.getKafkaProducerId();
    }
}
