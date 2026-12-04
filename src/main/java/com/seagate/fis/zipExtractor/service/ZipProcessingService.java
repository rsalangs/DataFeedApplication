package com.seagate.fis.zipExtractor.service;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.seagate.fis.zipExtractor.kafka.KafkaMessagePublisher;
import com.seagate.fis.zipExtractor.logging.LoggerProvider;
import com.seagate.fis.zipExtractor.model.ZipProcessingTask;
import com.seagate.fis.zipExtractor.monitoring.TimingData;
import com.seagate.fis.zipExtractor.registry.ServiceRegistry;
import com.seagate.fis.zipExtractor.util.ObjectMapperProvider;
import com.seagate.fis.zipExtractor.util.SimpleNestedZipExtractor;
import com.seagate.fis.zipExtractor.zip.OuterZipProcessor;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Enumeration;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.*;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;

//## JMX stuff ##
import javax.management.MBeanServer;
import javax.management.ObjectName;
import java.lang.management.ManagementFactory;

/**
 * Processes result ZIP files and publishes selected inner archives to Kafka.
 *
 * <p>Uses a bounded worker pool and task queue to process
 * {@link ZipProcessingTask} instances concurrently. Each task locates an
 * outer ZIP, extracts test-state metadata, and publishes eligible inner ZIPs
 * as Base64-encoded payloads. Large payloads are split into chunks before
 * being published.</p>
 *
 * <p>The bounded queue limits the amount of pending work and provides
 * backpressure when processing cannot keep pace with task submission.
 * Task results indicate successful acknowledgment of the output records
 * or a processing issue.</p>
 *
 * <p>The service manages the lifecycle of its worker threads and implements
 * {@link AutoCloseable} so processing resources can be shut down cleanly.</p>
 *
 * <p>{@literal @history} (2026-12-04) Publish single-message parametric ZIPs
 * with {@code CHUNK_INDEX = 0} and {@code TOTAL_CHUNKS = 1} so consumers can
 * use zero-based indexing for every payload.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */

public class ZipProcessingService implements AutoCloseable {
    private static final Logger logger = LoggerProvider.getLogger(ZipProcessingService.class);

    private KafkaMessagePublisher publisher;
    private ThreadPoolExecutor executor;
    private final int threadPoolSize;
    private final int queueCapacity;

    private final String pathPrefix;
    private final TimingData timingData = new TimingData();
    private final String producerID;
    private static final double CHUNK_PAYLOAD_RATIO = 0.75D;
    private static final double KAFKA_REQUEST_SAFETY_RATIO = 0.95D;

    public ZipProcessingService(int threadPoolSize, int queueCapacity) {
        this.threadPoolSize = threadPoolSize;
        this.queueCapacity = queueCapacity;
        this.pathPrefix = ServiceRegistry.getPathPrefix();
        this.producerID = ServiceRegistry.getKafkaProducerId();
    }

    public void init() {
        if (executor != null && !executor.isShutdown()) {
            logger.info("ZipProcessingService already initialized.");
            return;
        }

        try {
            MBeanServer mBeanServer = ManagementFactory.getPlatformMBeanServer();
            ObjectName objectName = new ObjectName("com.seagate.fis.zipExtractor.monitoring:type=TimingData");

            if (!mBeanServer.isRegistered(objectName))
              mBeanServer.registerMBean(timingData, objectName);

            logger.info("TimingData MBean registered successfully.");
        } catch (Exception e) {
            logger.error("Failed to register TimingData MBean", e);
        }

        logger.info("Initializing ZipProcessingService...");
        this.publisher = ServiceRegistry.getKafkaPublisher();

        this.executor = new ThreadPoolExecutor(
                threadPoolSize,
                threadPoolSize,
                0L,
                TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(queueCapacity),
                runnable -> {
                    Thread thread = new Thread(runnable);
                    thread.setName("ZipProcessingWorker-" + thread.getId());
                    thread.setDaemon(false);
                    return thread;
                },
                new ThreadPoolExecutor.AbortPolicy()
        );
    }

    public boolean submitTask(ZipProcessingTask task) {
        logger.info("Submitting task: {}", (task != null ? task.getFileName() : "null"));
        try {
            submitTaskAsync(task);
            logger.info("Task {} submitted to executor.", (task != null ? task.getFileName() : "null"));
            return true;
        } catch (RejectedExecutionException e) {
            logger.warn("Task queue full. Rejected task: {}", (task != null ? task.getFileName() : "null"));
            return false;
        } catch (RuntimeException e) {
            logger.warn("Unable to submit task: {}", (task != null ? task.getFileName() : "null"), e);
            return false;
        }
    }

    public Future<Boolean> submitTaskAsync(ZipProcessingTask task) {
        if (task == null) {
            return CompletableFuture.completedFuture(false);
        }
        if (executor == null || executor.isShutdown()) {
            throw new RejectedExecutionException("ZipProcessingService is not running");
        }
        return executor.submit(() -> process(task));
    }

    public boolean processTask(ZipProcessingTask task) {
        return process(task);
    }

    public static String getShortHostName(String hostName) {
        if (hostName == null) {
            return null;
        }

        int dot = hostName.indexOf('.');
        return (dot > 0) ? hostName.substring(0, dot) : hostName;
    }

    private boolean process(ZipProcessingTask task) {

        logger.info("Entered process() for file: {}", (task != null ? task.getFileName() : "null"));

        if (task == null) {
            logger.error("ZipProcessingTask is null");
            return false;
        }

        //#ORG String shortHostName = getShortHostName(task.getHost());
        String shortHostName = getShortHostName(task.getHost());

        Path hostDir = Paths.get(pathPrefix, shortHostName);

        Path outerZipPath;

        if (Files.isDirectory(hostDir)) {

            outerZipPath = hostDir
                    .resolve(task.getPath())
                    .resolve(task.getFileName());

        } else {

            outerZipPath = Paths.get(
                    pathPrefix,
                    task.getPath(),
                    task.getFileName());
        }

//        try { Path outerZipPath = Paths.get(pathPrefix + shortHostName + File.separator + task.getPath(), task.getFileName());
        try {

            List<CompletableFuture<RecordMetadata>> publishFutures = new ArrayList<>();

            if (!outerZipPath.toFile().exists()) {
                logger.warn("Outer ZIP file not found: {}", outerZipPath);
                return publishDfaExceptionIssue(task, outerZipPath, "Outer ZIP file not found");
            }

            try (ZipFile outerZipFile = new ZipFile(outerZipPath.toFile())) {
                logger.debug("Outer ZIP file opened successfully: {}", outerZipPath);

                ArrayNode testTimeByStateArray = ObjectMapperProvider.getMapper().createArrayNode();
                try {
                    testTimeByStateArray = SimpleNestedZipExtractor.extractStateAndSeq(outerZipFile);
                    logger.info("Extracted TEST_TIME_BY_STATE: {} rows", (testTimeByStateArray != null ? testTimeByStateArray.size() : 0));
                } catch (Exception e) {
                    logger.warn("Unable to extract TEST_TIME_BY_STATE data. Continuing with fallback value: {}", e.getMessage(), e);
                    testTimeByStateArray = createTestTimeByStateIssueArray(
                            "Unable to open, read, or find TEST_TIME_BY_STATE file: " + e.getMessage());
                }

                long kafkaMaxRequestSize = ServiceRegistry.getKafkaProducerMaxRequestSize();
                long configuredChunkSize = ServiceRegistry.getMaxChunkSize(); // Fetch from config
                long maxChunkSize = Math.min(configuredChunkSize, kafkaMaxRequestSize);

                int innerZipEntryCount = 0;
                int includedInnerZipCount = 0;
                int processedInnerZipCount = 0;
                List<String> failedInnerZipNames = new ArrayList<>();
                List<String> unmatchedInnerZipNames = new ArrayList<>();
                Enumeration<? extends ZipEntry> entries = outerZipFile.entries();
                while (entries.hasMoreElements()) {
                    ZipEntry entry = entries.nextElement();
                    if (entry.isDirectory()) {
                        continue;
                    }

                    String innerZipName = entry.getName();
                    if (!innerZipName.toLowerCase(Locale.ROOT).endsWith(".zip")) {
                        continue;
                    }

                    innerZipEntryCount++;
                    if (!OuterZipProcessor.isIncludedInnerZip(innerZipName)) {
                        if (unmatchedInnerZipNames.size() < 10) {
                            unmatchedInnerZipNames.add(innerZipName);
                        }
                        continue;
                    }

                    includedInnerZipCount++;
                    try (InputStream innerStream = outerZipFile.getInputStream(entry)) {
                        publishInnerZip(task, innerStream, entry.getSize(), innerZipName,
                                maxChunkSize, testTimeByStateArray, publishFutures);
                        processedInnerZipCount++;
                    } catch (Exception e) {
                        if (isTestTimeByStateZip(innerZipName)) {
                            logger.warn("Unable to open or process TEST_TIME_BY_STATE inner ZIP {} from {}: {}",
                                    innerZipName, outerZipPath, e.getMessage(), e);
                            if (testTimeByStateArray.isEmpty()) {
                                testTimeByStateArray = createTestTimeByStateIssueArray(
                                        "Unable to open or read TEST_TIME_BY_STATE file: " + e.getMessage());
                            }
                        } else {
                            failedInnerZipNames.add(innerZipName);
                            logger.error("Error opening or processing inner ZIP file {} from {}: {}",
                                    innerZipName, outerZipPath, e.getMessage(), e);
                        }
                    }
                }

                if (includedInnerZipCount == 0) {
                    if (innerZipEntryCount == 0) {
                        logger.warn("Outer ZIP file opened but no inner ZIP entries were found: {}", outerZipPath);
                        return publishDfaExceptionIssue(task, outerZipPath,
                                "Outer ZIP file opened but no inner ZIP entries were found");
                    }

                    logger.warn("Outer ZIP file opened and found {} inner ZIP entries, but no inner ZIP names matched "
                                    + "the unload-always/supplementary list. First unmatched inner ZIP names: {}. File: {}",
                            innerZipEntryCount, unmatchedInnerZipNames, outerZipPath);
                    return publishDfaExceptionIssue(task, outerZipPath,
                            "Outer ZIP file opened and found " + innerZipEntryCount
                                    + " inner ZIP entries, but no inner ZIP names matched the unload-always/supplementary list");
                }

                if (processedInnerZipCount == 0) {
                    return publishDfaExceptionIssue(task, outerZipPath,
                            "Outer ZIP file opened but none of the inner ZIP files could be opened or processed: "
                                    + String.join(", ", failedInnerZipNames));
                }

                publisher.awaitAll(publishFutures);
                if (!failedInnerZipNames.isEmpty()) {
                    return publishDfaExceptionIssue(task, outerZipPath,
                            "One or more inner ZIP files could not be opened or processed: "
                                    + String.join(", ", failedInnerZipNames));
                }
                return true;
            } catch (IOException e) {
                logger.error("Outer ZIP file found but cannot be opened or read: {}", outerZipPath, e);
                return publishDfaExceptionIssue(task, outerZipPath,
                        "Outer ZIP file found but cannot be opened or read: " + e.getMessage());
            }
        } catch (Exception e) {
            logger.error("Error processing task for serial={} uuid={}", task.getSerial(), task.getTSeq(), e);
            //## Place to publish an error message to Kafka for the failed processing.
            return false;
        }
    }

    private void publishInnerZip(ZipProcessingTask task, InputStream innerStream, long rawSize, String innerZipName,
                                 long maxChunkSize, ArrayNode testTimeByStateArray,
                                 List<CompletableFuture<RecordMetadata>> publishFutures) throws IOException {
        if (rawSize >= 0) {
            long base64Length = calculateBase64Length(rawSize);
            if (base64Length > maxChunkSize) {
                logger.info("Inner ZIP file {} base64 size {} from raw size {} exceeds max chunk size {}. Splitting into chunks.",
                        innerZipName, base64Length, rawSize, maxChunkSize);
                publishInChunks(task, innerStream, rawSize, innerZipName, maxChunkSize, testTimeByStateArray, publishFutures);
            } else {
                publishSingleInnerZip(task, encodeStreamToBase64(innerStream), innerZipName, testTimeByStateArray, publishFutures);
            }
            return;
        }

        byte[] innerZipBytes = readAllBytes(innerStream);
        long fallbackRawSize = innerZipBytes.length;
        long base64Length = calculateBase64Length(fallbackRawSize);
        if (base64Length > maxChunkSize) {
            logger.info("Inner ZIP file {} base64 size {} from raw size {} exceeds max chunk size {}. Splitting into chunks.",
                    innerZipName, base64Length, fallbackRawSize, maxChunkSize);
            publishInChunks(task, new ByteArrayInputStream(innerZipBytes), fallbackRawSize,
                    innerZipName, maxChunkSize, testTimeByStateArray, publishFutures);
        } else {
            publishSingleInnerZip(task, Base64.getEncoder().encodeToString(innerZipBytes),
                    innerZipName, testTimeByStateArray, publishFutures);
        }
    }

    private void publishInChunks(ZipProcessingTask task, InputStream innerStream, long rawSize, String innerZipName, long maxChunkSize,
                                 ArrayNode testTimeByStateArray,
                                 List<CompletableFuture<RecordMetadata>> publishFutures) throws IOException {
        try {
            String parametricName = getParametricName(innerZipName);
            String messageId = buildMessageId(task, parametricName);
            int adjustedChunkSize = normalizeBase64ChunkSize(
                    calculateAdjustedChunkSize(task, parametricName, messageId, maxChunkSize, testTimeByStateArray));
            int rawChunkSize = (adjustedChunkSize / 4) * 3;

            long base64Length = calculateBase64Length(rawSize);
            int totalChunks = (int) ((base64Length + (long) adjustedChunkSize - 1) / adjustedChunkSize);
            byte[] rawBuffer = new byte[rawChunkSize];
            int chunkIndex = 0;

            int bytesRead;
            while ((bytesRead = readNextRawChunk(innerStream, rawBuffer)) != -1) {
                long chunkStartTime = System.currentTimeMillis();

                byte[] chunkBytes = bytesRead == rawBuffer.length ? rawBuffer : Arrays.copyOf(rawBuffer, bytesRead);
                String base64Chunk = Base64.getEncoder().encodeToString(chunkBytes);

                ObjectNode enrichedKeyNode = task.getKeyNode().deepCopy();
                enrichedKeyNode.put("PARAMETRIC_NAME", parametricName);

                ObjectNode enrichedValueNode = task.getValueNode().deepCopy();
                enrichedValueNode.put("MESSAGE_ID", messageId);
                enrichedValueNode.put("CHUNK_INDEX", chunkIndex);
                enrichedValueNode.put("TOTAL_CHUNKS", totalChunks);
                enrichedValueNode.put("DFA_PRODUCER_ID", producerID);
                enrichedValueNode.put("PARAMETRIC_BASE64_DATA", base64Chunk);

                // Adding the TEST_TIME_BY_STATE field if applicable to the first chunk only and
                // if the inner ZIP is not TEST_TIME_BY_STATE itself
                if (chunkIndex == 0
                        && !testTimeByStateArray.isEmpty()
                        && !isTestTimeByStateZip(parametricName)) {
                    enrichedValueNode.set("TEST_TIME_BY_STATE", testTimeByStateArray);
                }

                String topic = ServiceRegistry.getKafkaPubTopicPrefix() + parametricName + ServiceRegistry.getKafkaPubTopicSuffix();
                String keyJson = ObjectMapperProvider.getMapper().writeValueAsString(enrichedKeyNode);
                String valueJson = ObjectMapperProvider.getMapper().writeValueAsString(enrichedValueNode);

                validateMessageSize(keyJson, valueJson, innerZipName, chunkIndex);
                publishFutures.add(publisher.publishAsync(topic, keyJson, valueJson));
//                logger.debug("@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@   ----  Published chunk {} of {} to topic {} (key length: {}, value length: {})",
//                        chunkIndex + 1, totalChunks, topic, keyJson.length(), valueJson.length());

                long chunkEndTime = System.currentTimeMillis();
                long elapsedTime = chunkEndTime - chunkStartTime;
                timingData.recordTiming(parametricName + "_chunk_" + chunkIndex, elapsedTime);
                chunkIndex++;
            }

            if (chunkIndex != totalChunks) {
                throw new IOException("Expected " + totalChunks + " chunks for " + innerZipName
                        + " but produced " + chunkIndex);
            }
        } catch (IOException e) {
            logger.error("Error reading inner ZIP file {}: {}", innerZipName, e.getMessage(), e);
            throw e;
        }
    }

    private void publishSingleInnerZip(ZipProcessingTask task, String base64Encoded, String innerZipName,
                                       ArrayNode testTimeByStateArray,
                                       List<CompletableFuture<RecordMetadata>> publishFutures) throws IOException {
        try {
            ObjectNode enrichedKeyNode = task.getKeyNode().deepCopy();
            String parametricName = getParametricName(innerZipName);
            enrichedKeyNode.put("PARAMETRIC_NAME", parametricName);

            ObjectNode enrichedValueNode = task.getValueNode().deepCopy();
            enrichedValueNode.put("MESSAGE_ID", buildMessageId(task, parametricName));
            enrichedValueNode.put("CHUNK_INDEX", 0);
            enrichedValueNode.put("TOTAL_CHUNKS", 1);
            enrichedValueNode.put("DFA_PRODUCER_ID", producerID);
            enrichedValueNode.put("PARAMETRIC_BASE64_DATA", base64Encoded);

            if (!testTimeByStateArray.isEmpty() && !isTestTimeByStateZip(parametricName)) {
                enrichedValueNode.set("TEST_TIME_BY_STATE", testTimeByStateArray);
            }

            String topic = ServiceRegistry.getKafkaPubTopicPrefix() + parametricName + ServiceRegistry.getKafkaPubTopicSuffix();
            String keyJson = ObjectMapperProvider.getMapper().writeValueAsString(enrichedKeyNode);
            String valueJson = ObjectMapperProvider.getMapper().writeValueAsString(enrichedValueNode);

            validateMessageSize(keyJson, valueJson, innerZipName, 0);
            publishFutures.add(publisher.publishAsync(topic, keyJson, valueJson));
//            logger.debug("@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@@   ----  Published inner ZIP {} to topic {} (key length: {}, value length: {})",
//                    innerZipName, topic, keyJson.length(), valueJson.length());
        } catch (Exception e) {
            logger.error("Error processing inner ZIP file {}: {}", innerZipName, e.getMessage(), e);
            throw e;
        }
    }

    private int calculateAdjustedChunkSize(ZipProcessingTask task, String parametricName, String messageId,
                                           long maxChunkSize, ArrayNode testTimeByStateArray) throws IOException {
        long kafkaMaxRequestSize = ServiceRegistry.getKafkaProducerMaxRequestSize();
        long maxMessageSize = Math.min(maxChunkSize, kafkaMaxRequestSize);
        long defaultPayloadSize = (long) Math.floor(maxMessageSize * CHUNK_PAYLOAD_RATIO);

        ObjectNode keyTemplate = task.getKeyNode().deepCopy();
        keyTemplate.put("PARAMETRIC_NAME", parametricName);

        ObjectNode valueTemplate = task.getValueNode().deepCopy();
        valueTemplate.put("MESSAGE_ID", messageId);
        valueTemplate.put("CHUNK_INDEX", 0);
        valueTemplate.put("TOTAL_CHUNKS", Integer.MAX_VALUE);
        valueTemplate.put("DFA_PRODUCER_ID", producerID);
        valueTemplate.put("PARAMETRIC_BASE64_DATA", "");

        if (!testTimeByStateArray.isEmpty() && !isTestTimeByStateZip(parametricName)) {
            valueTemplate.set("TEST_TIME_BY_STATE", testTimeByStateArray);
        }

        String keyJson = ObjectMapperProvider.getMapper().writeValueAsString(keyTemplate);
        String valueJson = ObjectMapperProvider.getMapper().writeValueAsString(valueTemplate);
        long metadataBytes = keyJson.getBytes(StandardCharsets.UTF_8).length
                + valueJson.getBytes(StandardCharsets.UTF_8).length;
        long safeRequestBytes = (long) Math.floor(maxMessageSize * KAFKA_REQUEST_SAFETY_RATIO);
        long adjustedChunkSize = Math.min(defaultPayloadSize, safeRequestBytes - metadataBytes);

        if (adjustedChunkSize <= 0 || adjustedChunkSize > Integer.MAX_VALUE) {
            throw new IOException("Unable to create a valid chunk size for " + parametricName
                    + ". Metadata bytes=" + metadataBytes + ", max message bytes=" + maxMessageSize);
        }

        return (int) adjustedChunkSize;
    }

    private void validateMessageSize(String keyJson, String valueJson, String innerZipName, int chunkIndex) throws IOException {
        long messageBytes = keyJson.getBytes(StandardCharsets.UTF_8).length
                + valueJson.getBytes(StandardCharsets.UTF_8).length;
        long kafkaMaxRequestSize = ServiceRegistry.getKafkaProducerMaxRequestSize();

        if (messageBytes > kafkaMaxRequestSize) {
            throw new IOException("Kafka message for " + innerZipName + " chunk " + chunkIndex
                    + " is too large. Message bytes=" + messageBytes
                    + ", kafka.producer.max.request.size=" + kafkaMaxRequestSize);
        }
    }

    private long calculateBase64Length(long rawSize) {
        return ((rawSize + 2L) / 3L) * 4L;
    }

    private int normalizeBase64ChunkSize(int chunkSize) throws IOException {
        int normalized = chunkSize - (chunkSize % 4);
        if (normalized < 4) {
            throw new IOException("Adjusted chunk size is too small for Base64 chunking: " + chunkSize);
        }
        return normalized;
    }

    private String encodeStreamToBase64(InputStream inputStream) throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try (OutputStream base64Stream = Base64.getEncoder().wrap(buffer)) {
            copy(inputStream, base64Stream);
        }
        return new String(buffer.toByteArray(), StandardCharsets.US_ASCII);
    }

    private void copy(InputStream inputStream, OutputStream outputStream) throws IOException {
        byte[] data = new byte[8192];
        int bytesRead;
        while ((bytesRead = inputStream.read(data)) != -1) {
            outputStream.write(data, 0, bytesRead);
        }
    }

    private int readNextRawChunk(InputStream inputStream, byte[] buffer) throws IOException {
        int offset = 0;
        while (offset < buffer.length) {
            int bytesRead = inputStream.read(buffer, offset, buffer.length - offset);
            if (bytesRead == -1) {
                break;
            }
            offset += bytesRead;
        }
        return offset == 0 ? -1 : offset;
    }

    private String getParametricName(String innerZipName) {
        int zipIndex = innerZipName.toUpperCase(Locale.ROOT).lastIndexOf(".ZIP");
        if (zipIndex <= 0) {
            throw new IllegalArgumentException("Inner ZIP name must end with .zip: " + innerZipName);
        }
        return innerZipName.substring(0, zipIndex);
    }

    private String buildMessageId(ZipProcessingTask task, String parametricName) {
        return task.getSerial() + "|" + task.getTSeq() + "|" + task.getFileName() + "|" + parametricName;
    }

    private ArrayNode createTestTimeByStateIssueArray(String message) {
        ArrayNode issueArray = ObjectMapperProvider.getMapper().createArrayNode();
        ObjectNode issueNode = ObjectMapperProvider.getMapper().createObjectNode();
        issueNode.put("STATE_NAME", message);
        issueNode.put("SEQ", "");
        issueArray.add(issueNode);
        return issueArray;
    }

    private boolean isTestTimeByStateZip(String innerZipName) {
        String normalizedName = innerZipName.replace('\\', '/');
        int lastSlash = normalizedName.lastIndexOf('/');
        String fileName = lastSlash >= 0 ? normalizedName.substring(lastSlash + 1) : normalizedName;
        return fileName.equalsIgnoreCase("TEST_TIME_BY_STATE")
                || fileName.equalsIgnoreCase("TEST_TIME_BY_STATE.ZIP");
    }

    private byte[] readAllBytes(InputStream inputStream) throws IOException {
        try (ByteArrayOutputStream buffer = new ByteArrayOutputStream()) {
            byte[] data = new byte[8192];
            int bytesRead;
            while ((bytesRead = inputStream.read(data, 0, data.length)) != -1) {
                buffer.write(data, 0, bytesRead);
            }
            return buffer.toByteArray();
        }
    }

    private boolean publishDfaExceptionIssue(ZipProcessingTask task, Path outerZipPath, String errorMsg) {
        try {
            ObjectNode resultFileIssueMessage = ObjectMapperProvider.getMapper().createObjectNode();
            resultFileIssueMessage.put("host", task.getHost());
            resultFileIssueMessage.put("path", task.getPath());
            resultFileIssueMessage.put("fileName", task.getFileName());
            resultFileIssueMessage.put("error", errorMsg);
            resultFileIssueMessage.put("DFA_PRODUCER_ID", producerID);

            String resultFileIssueJson = ObjectMapperProvider.getMapper().writeValueAsString(resultFileIssueMessage);

            String resultsfileIssueTopic = ServiceRegistry.getKafkaDfaExceptionTopic();
            CompletableFuture<RecordMetadata> publishFuture =
                    publisher.publishAsync(resultsfileIssueTopic, task.getFileName(), resultFileIssueJson);
            publisher.awaitAll(java.util.Collections.singletonList(publishFuture));

            logger.info(errorMsg + " - {}", task.getHost() + File.pathSeparator + task.getPath()
                    + File.pathSeparator + task.getFileName());
            return true;
        } catch (Exception e) {
            logger.error("Failed to publish DFA exception issue for file: {}", outerZipPath, e);
            return false;
        }
    }

    @Override
    public void close() {
        logger.info("Shutting down ZipProcessingService...");
        if (executor != null) {
            executor.shutdown();
            try {
                if (!executor.awaitTermination(30, TimeUnit.SECONDS)) {
                    logger.warn("ZipProcessingService did not stop within timeout; forcing shutdown.");
                    executor.shutdownNow();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                executor.shutdownNow();
            }
        }
        if (publisher != null) {
            publisher.close();
        }
    }

}
