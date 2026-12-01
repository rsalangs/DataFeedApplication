package com.seagate.fis.zipExtractor.config;

import com.seagate.fis.zipExtractor.registry.UnloadAlwaysRegistry;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Properties;


/**
 * Loads runtime configuration from a properties file or input stream.
 *
 * <p>Provides typed settings for Kafka clients, ZIP processing, and file output,
 * and initializes the inner ZIP inclusion list from the configured sources.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class AppConfig {
    private final Properties properties = new Properties();

    private String postgresJdbcUrl;
    private String postgresUser;
    private String postgresPassword;
    private String postgresDriver;
    public String getPostgresJdbcUrl() {
        return get("postgresJdbcUrl");
    }

    public String getPostgresUser() {
        return get("postgresUser");
    }

    public String getPostgresPassword() {
        return get("postgresPassword");
    }

    public String getPostgresDriver() {
        return get("postgresDriver");
    }

    // Call this during application startup
    public void initializeRegistries() {
        UnloadAlwaysRegistry.loadFromDatabase(
                this.getPostgresJdbcUrl(),
                this.getPostgresUser(),
                this.getPostgresPassword()
        );

    }

    public void initializeSupplementalRegistry() {
        String supplementListPath = getUnloadAlwaysSupplementListPath();
        if (supplementListPath != null && !supplementListPath.isEmpty()) {
            UnloadAlwaysRegistry.loadFromFile(supplementListPath);
        }
    }

    private String kafkaProducerId;
    private String hostName;

    // Constructor that accepts a file path
    public AppConfig(String filename) {

        try (InputStream in = getClass().getClassLoader().getResourceAsStream(filename)) {
            if (in == null) throw new IOException("Config file not found: " + filename);
            properties.load(in);
            initializeKafkaProducerId();
        } catch (IOException e) {
            throw new RuntimeException("Failed to load config: " + filename, e);
        }
    }

    // Constructor that accepts an InputStream
    public AppConfig(InputStream inputStream) {
        try {
            if (inputStream == null) throw new IOException("InputStream is null");
            properties.load(inputStream);
            initializeKafkaProducerId();
        } catch (IOException e) {
            throw new RuntimeException("Failed to load config from InputStream", e);
        }
    }

    public Properties getKafkaProperties() {
        Properties kafkaProps = new Properties();
        for (String key : properties.stringPropertyNames()) {
            if (key.startsWith("kafka.")) {
                kafkaProps.put(key.substring(6), properties.getProperty(key));
            }
        }
        return kafkaProps;
    }

    public String get(String key) {
        return properties.getProperty(key);
    }


    public String getString(String key, String defaultValue) {
        String value = properties.getProperty(key);
        return value != null ? value : defaultValue;
    }

    public int getInt(String key, int defaultValue) {
        String value = properties.getProperty(key);
        return value != null ? Integer.parseInt(value) : defaultValue;
    }

    public boolean isKafkaMode() {
        return "kafka".equalsIgnoreCase(get("mode"));
    }

    public boolean isCsvMode() {
        return "csv".equalsIgnoreCase(get("mode"));
    }

    public boolean isCsvEnabled() {
        return Boolean.parseBoolean(getString("write.csv", "false"));
    }

    public boolean isOrcEnabled() {
        return Boolean.parseBoolean(getString("write.orc", "false"));
    }

    public boolean isCsvGzipEnabled() {
        return Boolean.parseBoolean(getString("write.csv.gzip", "false"));
    }

    public String getKafkaBootstrapServers() {
        return get("kafka.bootstrap.servers");
    }

    public String getKafkaProducerBootstrapServers() {
        return getString("kafka.producer.bootstrap.servers", getKafkaBootstrapServers());
    }

    public String getKafkaGroupId() {
        return getString("kafka.group.id", "stx-gfit-seatrack-std-header-group");
    }

    public String getKafkaConsumerGroup() {
        return getString("kafka.group.id", "stx-gfit-seatrack-std-header-group");
    }

    public String getKafkaClientId() {
        return getString("kafka.client.id", "").trim();
    }

    public int getKafkaPollDurationMs() {
        return Integer.parseInt(getString("kafka.poll.duration.ms", "100"));
    }

    public int getKafkaMaxPollRecords() {
        return Integer.parseInt(getString("kafka.max.poll.records", "100"));
    }

    public int getKafkaMaxPollIntervalMs() {
        return Integer.parseInt(getString("kafka.max.poll.interval.ms", "900000"));
    }

    public int getKafkaSessionTimeoutMs() {
        return Integer.parseInt(getString("kafka.session.timeout.ms", "45000"));
    }

    public int getKafkaHeartbeatIntervalMs() {
        return Integer.parseInt(getString("kafka.heartbeat.interval.ms", "15000"));
    }

    public String getKafkaGroupInstanceId() {
        String systemValue = System.getProperty("kafka.group.instance.id", "").trim();
        if (!systemValue.isEmpty()) {
            return systemValue;
        }

        String envValue = System.getenv("KAFKA_GROUP_INSTANCE_ID");
        if (envValue != null && !envValue.trim().isEmpty()) {
            return envValue.trim();
        }

        return getString("kafka.group.instance.id", "").trim();
    }

    public String getKafkaPubTopicPrefix() {
        return getString("kafka.topic.pub.prefix", "STX_DRV_DFA_");
    }
    public String getKafkaPubTopicSuffix() {
        return getString("kafka.topic.pub.suffix", "_TOPIC");

    }
    public String getKafkaConsumeTopic() {
        return getString("kafka.consume.topic", "STX_GFIT_SEATRACK_COMPOSITE_HEADER_TOPIC");
    }

    public String getKafkaSchemaRegistryUrl() {
        return get("kafka.schema.registry.url");
    }
    public String getKafkaAvroSerializer() {
        return get("kafka.avro.serializer");
    }
    public String getKafkaAvroDeserializer() {
        return get("kafka.avro.deserializer");
    }
    public String getKafkaKeyDeserializer() {
        return get("kafka.key.deserializer");
    }
    public String getKafkaValueDeserializer() {
        return get("kafka.value.deserializer");
    }
    public String getKafkaAutoOffsetReset() {
        return getString("kafka.auto.offset.reset", "latest");
    }

    public int getMaxBackoffMs(int defaultValue) {
        return getInt("max.backoff.ms", defaultValue);
    }

    public String getKafkaFileNotFoundTopic() {
        return get("kafka.filenotfound.topic");
    }

    public String getKafkaDfaExceptionTopic() {
        return get("kafka.dfa.exception.topic");
    }

    public int getMaxZipFileSize() {
        return getInt("max.zip.file.size", 10485760); // Default: 10 MB
    }

    public long getKafkaProducerMaxRequestSize() {
        return Long.parseLong(getString("kafka.producer.max.request.size", "5242880")); // Default: 5 MB
    }

    public long getMaxChunkSize() {
        //return Long.parseLong(getString("max.chunk.size", "2097152")); // Default: 2 MB
        return Long.parseLong(getString("max.chunk.size", "1048576")); // Default: 1 MB
    }

    public String getUnloadAlwaysSupplementListPath() {
        return get("unload.always.supplement.list");
    }

    public boolean isUnloadAlwaysDatabaseLoadEnabled() {
        return Boolean.parseBoolean(getString("unload.always.database.load.enabled", "true"));
    }

    public String getPathPrefix() {
        //#ORG return get("path.prefix");
        return getString("path.prefix", "");
    }

    public int getKafkaLingerMs() {
        return Integer.parseInt(getString("kafka.linger.ms", "10"));
    }

    public int getKafkaBatchSize() {
        return Integer.parseInt(getString("kafka.batch.size", "32768"));
    }

    public long getKafkaProducerBufferMemory() {
        long configured = Long.parseLong(getString("kafka.producer.buffer.memory", "67108864"));
        long minimum = Math.max(33554432L, getKafkaProducerMaxRequestSize() * 4L);
        return Math.max(configured, minimum);
    }

    public int getKafkaProducerMaxInFlightRequests() {
        return Integer.parseInt(getString("kafka.producer.max.in.flight.requests.per.connection", "5"));
    }

    public String getKafkaProducerCompressionType() {
        return getString("kafka.compression.type",
                getString("kafka.producer.compression.type", "snappy"));
    }

    public int getKafkaProducerDeliveryTimeoutMs() {
        return Integer.parseInt(getString("kafka.producer.delivery.timeout.ms", "120000"));
    }

    public int getKafkaProducerRequestTimeoutMs() {
        return Integer.parseInt(getString("kafka.producer.request.timeout.ms", "30000"));
    }

    public int getKafkaProducerMaxBlockMs() {
        return Integer.parseInt(getString("kafka.producer.max.block.ms", "60000"));
    }

    public int getKafkaCommitRetries() {
        return Integer.parseInt(getString("kafka.commit.retries", "3"));
    }

    public int getKafkaCommitRetryBackoffMs() {
        return Integer.parseInt(getString("kafka.commit.retry.backoff.ms", "500"));
    }

    public int getKafkaProcessingRetryBackoffMs() {
        return Integer.parseInt(getString("kafka.processing.retry.backoff.ms", "5000"));
    }

    public int getKafkaRebalanceDrainTimeoutMs() {
        return Integer.parseInt(getString("kafka.rebalance.drain.timeout.ms", "30000"));
    }

    public boolean isProducerConfigTransactionEnabled() {
        return Boolean.parseBoolean(getString("producer.config.transaction", "false"));
    }


    // Helper to initialize kafkaProducerId
    private void initializeKafkaProducerId() {
        String prefix = getString("kafka.producer.id.prefix", "").trim();
        if (prefix.isEmpty()) {
            System.err.println("ERROR: 'kafka.producer.id.prefix' must be set in config.properties.");
            System.err.println("Example: LCO-DFA-01-  (where LCO = site, DFA = application name, 01 = instance number)");
            System.exit(1);
        }

        String instanceId = getString("kafka.instance.id", "").trim();
        String systemInstanceId = System.getProperty("kafka.instance.id", "").trim();
        String envInstanceId = System.getenv("KAFKA_INSTANCE_ID");

        if (!systemInstanceId.isEmpty()) {
            instanceId = systemInstanceId;
        } else if (envInstanceId != null && !envInstanceId.trim().isEmpty()) {
            instanceId = envInstanceId.trim();
        }

        if (instanceId.isEmpty()) {
            instanceId = java.lang.management.ManagementFactory.getRuntimeMXBean().getName().split("@")[0];
        }

        kafkaProducerId = prefix + "-" + instanceId + "-" + getHostName();
    }

    public String getKafkaProducerId() {
        return kafkaProducerId;
    }

    public String getHostName() {
        if (hostName == null) {
            try {
                hostName = InetAddress.getLocalHost().getHostName();
            } catch (UnknownHostException e) {
                hostName = "unknown";
            }
        }
        return hostName;
    }
}

