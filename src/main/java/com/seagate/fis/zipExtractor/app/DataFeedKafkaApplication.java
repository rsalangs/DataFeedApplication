package com.seagate.fis.zipExtractor.app;

import com.seagate.fis.zipExtractor.config.AppConfig;
import com.seagate.fis.zipExtractor.kafka.KafkaConsumerWithBackoffPressure;
import com.seagate.fis.zipExtractor.logging.LoggerProvider;
import com.seagate.fis.zipExtractor.registry.ServiceRegistry;
import com.seagate.fis.zipExtractor.service.ZipProcessingService;
import org.slf4j.Logger;

import java.net.UnknownHostException;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CountDownLatch;
import java.util.Properties;

import java.io.*;

/**
 * Runs the Kafka data feed that consumes source records and submits them
 * for ZIP processing.
 *
 * <p>Loads the application configuration and initializes the
 * {@link ZipProcessingService} with the configured thread pool and queue
 * capacity. A {@link KafkaConsumerWithBackoffPressure} consumes Kafka
 * messages and applies backoff when processing pressure increases.</p>
 *
 * <p>A JVM shutdown hook signals the consumer to stop gracefully, while
 * a latch coordinates shutdown with the main thread. Initialization and
 * runtime failures are logged for troubleshooting.</p>* 
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 * 
 *  * @history
 * 17-09-2025 -
 * 1. Add a CountDownLatch to coordinate the shutdown process.
 * 2. Use the CountDownLatch to block the main thread until the shutdown hook is triggered.
 * 3. Ensure all resources (e.g., Kafka consumer, ZipProcessingService) are properly closed in the shutdown hook.
 * 4. Log the shutdown process to track its progress.
 */
public class DataFeedKafkaApplication {
    //private static final Logger logger = LoggerProvider.getLogger(DataFeedKafkaApplication.class);
    private static final Logger logger = LoggerProvider.getLogger(DataFeedKafkaApplication.class);

    public static void main(String[] args) throws UnknownHostException {

        AppConfig config = loadConfiguration();

        ServiceRegistry.init(config);

        if (config.isUnloadAlwaysDatabaseLoadEnabled()) {
            config.initializeRegistries();
        } else {
            config.initializeSupplementalRegistry();
            logger.info("UnloadAlwaysRegistry database initialization disabled by config.");
        }

        logStartupInfo();

        int threadPoolSize = config.getInt("thread.pool.size", Runtime.getRuntime().availableProcessors());
        int queueCapacity = config.getInt("queue.capacity", 1000);
        int maxBackoffMs = config.getInt("max.backoff.ms", 5000);

        Instant startTime = Instant.now();
        CountDownLatch shutdownLatch = new CountDownLatch(1);

        try (ZipProcessingService zipProcessingService = new ZipProcessingService(threadPoolSize, queueCapacity)) {
            zipProcessingService.init();
            KafkaConsumerWithBackoffPressure consumer = new KafkaConsumerWithBackoffPressure(config, zipProcessingService);

            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                logger.info("Shutdown signal received. Stopping application...");
                try {
                    if (consumer != null) {
                        consumer.shutdown();
                    }
                } catch (Exception e) {
                    logger.error("Error shutting down Kafka consumer: ", e);
                }
                /* Do NOT close zipProcessingService here; it is closed in the polling
                   thread's finally block
                try {
                    if (zipProcessingService != null) {
                        zipProcessingService.close();
                    }
                } catch (Exception e) {
                    logger.error("Error shutting down ZipProcessingService: ", e);
                }*/

                Instant endTime = Instant.now();
                Duration elapsedTime = Duration.between(startTime, endTime);
                logger.info("Application processed all messages in {} seconds.", elapsedTime.getSeconds());
                logger.info("Application shutdown complete.");
                shutdownLatch.countDown();
            }));

            try {
                consumer.startWithBackoff(maxBackoffMs);
            } catch (Exception e) {
                logger.error("Application encountered an error: ", e);
            }

            try {
                shutdownLatch.await();
            } catch (InterruptedException e) {
                logger.warn("Shutdown latch interrupted: ", e);
                Thread.currentThread().interrupt();
            }
            logger.info("DataFeedKafkaApplication has stopped.");

        } catch (Exception e) {
            logger.error("Error initializing ZipProcessingService: ", e);
        }
    }

    private  static AppConfig loadConfiguration() {

        String configPath = System.getProperty("user.dir")
                + System.getProperty("file.separator")
                + "config.properties";

        logger.info("Loading configuration from {}", configPath);

        try (InputStream inputStream = new FileInputStream(configPath)) {
            return new AppConfig(inputStream);
        } catch (IOException e) {
            logger.error("Failed to load configuration file {}", configPath, e);
            throw new RuntimeException("Unable to load configuration", e);
        }
    }

    private static void logStartupInfo() {

        Properties props = new Properties();

        try (InputStream is =
                     DataFeedKafkaApplication.class
                             .getClassLoader()
                             .getResourceAsStream("version.properties")) {

            if (is == null) {

                logger.warn("version.properties not found");
                return;
            }

            props.load(is);

            logger.info(
                    "Starting {} version {}",
                    props.getProperty("app.name", "DataFeedKafkaApplication"),
                    props.getProperty("app.version", "unknown"));

            logger.info(
                    "Build Time {}",
                    props.getProperty("app.buildTime", "unknown"));

        } catch (IOException e) {

            logger.warn("Unable to load version.properties", e);
        }
    }

}
