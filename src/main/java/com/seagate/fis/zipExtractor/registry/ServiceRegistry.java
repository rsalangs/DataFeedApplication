package com.seagate.fis.zipExtractor.registry;

import com.seagate.fis.zipExtractor.config.AppConfig;
import com.seagate.fis.zipExtractor.factory.ServiceFactory;
import com.seagate.fis.zipExtractor.kafka.KafkaMessagePublisher;
import com.seagate.fis.zipExtractor.logging.LoggerProvider;
import com.seagate.fis.zipExtractor.util.ParametricDataBuffer;

import org.slf4j.Logger;

import java.net.UnknownHostException;
import java.nio.file.Path;



/**
 * ZipProcessingService - A multi-threaded service designed for parallel ZIP processing
 * in a production environment with a high throughput of messages.
 *
 * <p>
 * Purpose:
 * Manages the processing of ZIP files using a bounded worker pool and task queue.
 * The service locates and processes outer ZIP files, extracts test-state metadata,
 * identifies eligible inner ZIP files, Base64-encodes their contents, and publishes
 * the resulting records to Kafka or writes them to CSV.
 * </p>
 *
 * <p>
 * Large Base64 payloads can be split into smaller chunks before being published to
 * Kafka. Task results provide acknowledgment of successfully produced output records
 * or information about processing issues encountered during execution.
 * </p>
 *
 * <p>
 * Key Features:
 * </p>
 *
 * <p>
 * 1. Concurrency:
 * Uses a configurable thread pool and bounded task queue to process multiple ZIP
 * processing tasks concurrently.
 * </p>
 *
 * <p>
 * 2. Scalability:
 * The thread pool size and queue capacity can be configured to match the available
 * system resources and expected workload.
 * </p>
 *
 * <p>
 * 3. Asynchronous Processing:
 * Tasks are submitted to a bounded queue and processed independently by worker
 * threads, allowing ZIP processing to occur concurrently with task submission.
 * </p>
 *
 * <p>
 * 4. High Throughput:
 * Designed to efficiently process a large volume of ZIP files by distributing work
 * across multiple worker threads.
 * </p>
 *
 * <p>
 * 5. ZIP Processing:
 * Each task can perform operations including:
 * </p>
 * <ul>
 *     <li>Locating and scanning an outer ZIP file.</li>
 *     <li>Extracting test-state metadata.</li>
 *     <li>Identifying eligible inner ZIP files for processing.</li>
 *     <li>Extracting selected inner ZIP contents.</li>
 *     <li>Base64-encoding ZIP payloads.</li>
 *     <li>Splitting large payloads into smaller chunks when required.</li>
 *     <li>Publishing output records to Kafka or writing them to CSV.</li>
 * </ul>
 *
 * <p>
 * 6. Task Submission:
 * Processing work is represented by a {@code ZipProcessingTask}. Tasks are submitted
 * using {@code submitTask()} and placed into the bounded task queue for execution by
 * available worker threads. If the queue reaches capacity, additional task submissions
 * are handled according to the configured queue and rejection behavior.
 * </p>
 *
 * <p>
 * 7. Task Execution and Results:
 * Worker threads execute submitted tasks independently. A task result represents
 * acknowledgment of successfully produced output records or provides information
 * about a processing issue encountered while handling the ZIP file.
 * </p>
 *
 * <p>
 * 8. Error Handling:
 * Errors encountered during ZIP processing or task execution are logged to provide
 * visibility into processing failures and operational issues.
 * </p>
 *
 * <p>
 * 9. Lifecycle Management:
 * The service is started using {@code init()} and implements {@link AutoCloseable}
 * so that resources can be released through {@code close()}. During shutdown, the
 * worker pool is terminated and remaining tasks are handled according to the
 * service's shutdown behavior.
 * </p>
 *
 * <p>
 * Usage:
 * </p>
 * <ul>
 *     <li>Initialize the service with the required Kafka properties, thread pool size,
 *         and queue capacity.</li>
 *     <li>Start the service using {@code init()}.</li>
 *     <li>Submit {@code ZipProcessingTask} instances using {@code submitTask()}.</li>
 *     <li>Allow worker threads to process submitted tasks in parallel.</li>
 *     <li>Call {@code close()} to perform an orderly shutdown when processing is complete.</li>
 * </ul>
 *
 * <p>
 * Summary:
 * {@code ZipProcessingService} acts as the coordination layer between task producers,
 * such as a ZIP scanner or Kafka-related workflow, and the ZIP processing logic.
 * It provides controlled concurrency, bounded resource usage, large-payload handling,
 * and lifecycle management for efficient and reliable ZIP processing.
 * </p>
 *
 * 
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class ServiceRegistry {
    private static final Logger logger = LoggerProvider.getLogger(ServiceRegistry.class);
    private static ServiceFactory factory;
    private static KafkaMessagePublisher kafkaPublisher;
    private static Path csvOutputDir;
    private static Path zipInputDir;
    private static boolean kafkaMode;
    private static boolean csvMode;
    private static boolean orcEnabled;

    private static ParametricDataBuffer csvBuffer;


    public static void init(AppConfig config) throws UnknownHostException {
        logger.info("🔧 Initializing ServiceRegistry...");
        factory = new ServiceFactory(config);

        kafkaMode = factory.isKafkaMode();
        csvMode = factory.isCsvMode();

        //## This is where we set the input/output directories. But we need to changes this
        //## since we are getting the input dir from the message.
        zipInputDir = factory.getZipInputDir();

        csvOutputDir = factory.getCsvOutputDir();
        orcEnabled = factory.isOrcEnabled();

        //if (kafkaMode) {
        kafkaPublisher = factory.createKafkaPublisher();
        logger.info("KafkaPublisher initialized.");
        //}

        if (csvMode || orcEnabled) {
            Path outputDir = factory.getCsvOutputDir();
            int rowLimit = Integer.parseInt(config.getString("batch.row.limit", "10000"));
            int timeout = Integer.parseInt(config.getString("batch.timeout.seconds", "30"));
            boolean writeCsv = factory.isCsvEnabled();
            boolean writeOrc = factory.isOrcEnabled();
            boolean gzipCsv = factory.isCsvGzipEnabled();
            csvBuffer = new ParametricDataBuffer(outputDir, rowLimit, timeout, writeCsv, writeOrc, gzipCsv);
        }

    }

    public static KafkaMessagePublisher getKafkaPublisher() {
        return kafkaPublisher;
    }

    public static Path getCsvOutputDir() {
        return csvOutputDir;
    }

    public static Path getZipInputDir() {
        return zipInputDir;
    }

    public static boolean isKafkaMode() {
        return kafkaMode;
    }

    public static boolean isCsvMode() {
        return csvMode;
    }

    public static boolean isOrcEnabled() {
        return orcEnabled;
    }

    public static String getKafkaPubTopicPrefix() {
        return factory.getKafkaPubTopicPrefix();
    }

    public static String getKafkaPubTopicSuffix() {
        return factory.getKafkaPubTopicSuffix();
    }

    public static String getKafkaConsumeTopic() {
        return factory.getKafkaConsumeTopic();
    }

    public static String getKafkaFileNotFoundTopic() {
        return factory.getKafkaFileNotFoundTopic();
    }

    public static String getKafkaDfaExceptionTopic() {
        return factory.getKafkaDfaExceptionTopic();
    }

    public static int getMaxZipFileSize() {
        return factory.getMaxZipFileSize();
    }

    public static ServiceFactory getFactory() {
        return factory;
    }

    public static ParametricDataBuffer getCsvBuffer() {
        return csvBuffer;
    }

    public static long getKafkaProducerMaxRequestSize() {
        return factory.getKafkaProducerMaxRequestSize();
    }

    public static long getMaxChunkSize() {
        return factory.getMaxChunkSize();
    }

    public static String getBootstrapServers() {
        return factory.getKafkaBootstrapServers();
    }

    public static String getKafkaProducerBootstrapServers() {
        return factory.getKafkaProducerBootstrapServers();
    }

    public static String getUnloadAlwaysSupplementListPath() {
        return factory.getUnloadAlwaysSupplementListPath();
    }

    public static String getPathPrefix() {
        return factory.getPathPrefix();
    }

    public static int getKafkaLingerMs() {
        return factory.getKafkaLingerMs();
    }

    public static int getKafkaBatchSize() {
        return factory.getKafkaBatchSize();
    }

    public static boolean isProducerConfigTransactionEnabled() {
        return factory.isProducerConfigTransactionEnabled();
    }

    public static String getKafkaProducerId() {
        return factory.getKafkaProducerId();
    }
}


