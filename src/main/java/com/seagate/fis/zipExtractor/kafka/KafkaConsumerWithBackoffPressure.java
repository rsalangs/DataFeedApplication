package com.seagate.fis.zipExtractor.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.seagate.fis.zipExtractor.config.AppConfig;
import com.seagate.fis.zipExtractor.logging.LoggerProvider;
import com.seagate.fis.zipExtractor.model.ZipProcessingTask;
import com.seagate.fis.zipExtractor.registry.ServiceRegistry;
import com.seagate.fis.zipExtractor.service.ZipProcessingService;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Consumes source Kafka records with at most one active ZIP task per partition.
 *
 * <p>Pauses partitions with pending work or a retry delay. Commits source offsets
 * after successful processing and target-cluster acknowledgments, preserving
 * partition order and providing at-least-once delivery.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class KafkaConsumerWithBackoffPressure {
    private static final Logger logger = LoggerProvider.getLogger(KafkaConsumerWithBackoffPressure.class);

    private final KafkaConsumer<String, String> consumer;
    private final ZipProcessingService zipProcessingService;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final AppConfig config;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final Map<TopicPartition, Deque<ConsumerRecord<String, String>>> bufferedRecords = new HashMap<>();
    private final Map<TopicPartition, InFlightRecord> inFlightRecords = new HashMap<>();
    private final Map<TopicPartition, Long> retryPausedUntilMs = new HashMap<>();
    private final int commitRetries;
    private final int commitRetryBackoffMs;
    private final int processingRetryBackoffMs;
    private final int rebalanceDrainTimeoutMs;

    public KafkaConsumerWithBackoffPressure(AppConfig config, ZipProcessingService zipProcessingService) {
        this.config = config;
        this.zipProcessingService = zipProcessingService;
        this.commitRetries = config.getKafkaCommitRetries();
        this.commitRetryBackoffMs = config.getKafkaCommitRetryBackoffMs();
        this.processingRetryBackoffMs = config.getKafkaProcessingRetryBackoffMs();
        this.rebalanceDrainTimeoutMs = config.getKafkaRebalanceDrainTimeoutMs();
        this.consumer = new KafkaConsumer<>(createConsumerProperties(config));
        this.consumer.subscribe(
                Collections.singletonList(ServiceRegistry.getKafkaConsumeTopic()),
                new ConsumerRebalanceListener() {
                    @Override
                    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                        handlePartitionsRevoked(partitions);
                    }

                    @Override
                    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                        logger.info("Kafka partitions assigned: {}", partitions);
                    }
                });
    }

    private Properties createConsumerProperties(AppConfig config) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.getKafkaBootstrapServers());
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, config.getKafkaClientId());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, config.getKafkaConsumerGroup());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, config.getKafkaAutoOffsetReset());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, String.valueOf(config.getKafkaMaxPollRecords()));
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, String.valueOf(config.getKafkaMaxPollIntervalMs()));
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, String.valueOf(config.getKafkaSessionTimeoutMs()));
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, String.valueOf(config.getKafkaHeartbeatIntervalMs()));

        String groupInstanceId = config.getKafkaGroupInstanceId();
        if (!groupInstanceId.isEmpty()) {
            props.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, groupInstanceId);
        }

        return props;
    }

    public void startWithBackoff(int maxBackoffMs) {
        logger.info("Starting Kafka consumer with backoff...");

        try {
            Duration pollDuration = Duration.ofMillis(config.getKafkaPollDurationMs());
            int backoffMs = 100;

            while (running.get()) {
                drainCompletedRecords();
                dispatchBufferedRecords();
                updatePartitionPauseState();

                ConsumerRecords<String, String> records = consumer.poll(pollDuration);

                if (records.isEmpty()) {
                    if (inFlightRecords.isEmpty() && !hasBufferedRecords()) {
                        logger.debug("No messages received. Backing off for {} ms...", backoffMs);
                        TimeUnit.MILLISECONDS.sleep(backoffMs);
                        backoffMs = Math.min(backoffMs * 2, maxBackoffMs);
                    }
                } else {
                    backoffMs = 100;
                    bufferRecords(records);
                    dispatchBufferedRecords();
                    updatePartitionPauseState();
                }
            }
        } catch (WakeupException we) {
            logger.info("Kafka consumer wakeup triggered for shutdown.");
        } catch (Exception e) {
            logger.error("Error in Kafka consumer: ", e);
        } finally {
            try {
                waitForAllInFlight(rebalanceDrainTimeoutMs);
                drainCompletedRecords();
            } catch (Exception e) {
                logger.error("Error while draining in-flight records during shutdown.", e);
            }
            closeResources();
        }
    }

    private void bufferRecords(ConsumerRecords<String, String> records) {
        for (TopicPartition partition : records.partitions()) {
            Deque<ConsumerRecord<String, String>> partitionBuffer =
                    bufferedRecords.computeIfAbsent(partition, ignored -> new ArrayDeque<>());
            for (ConsumerRecord<String, String> record : records.records(partition)) {
                partitionBuffer.add(record);
            }
        }
    }

    private void dispatchBufferedRecords() {
        Set<TopicPartition> assignment = consumer.assignment();
        for (TopicPartition partition : new ArrayList<>(bufferedRecords.keySet())) {
            if (!assignment.contains(partition)
                    || inFlightRecords.containsKey(partition)
                    || isRetryPaused(partition)) {
                continue;
            }

            Deque<ConsumerRecord<String, String>> partitionBuffer = bufferedRecords.get(partition);
            if (partitionBuffer == null || partitionBuffer.isEmpty()) {
                continue;
            }

            ConsumerRecord<String, String> record = partitionBuffer.poll();
            try {
                ZipProcessingTask task = toTask(record);
                Future<Boolean> future = zipProcessingService.submitTaskAsync(task);
                inFlightRecords.put(partition, new InFlightRecord(record, future));
                logger.info("Submitted source record {}-{} offset {} for file {}",
                        record.topic(), record.partition(), record.offset(), task.getFileName());
            } catch (RejectedExecutionException e) {
                partitionBuffer.addFirst(record);
                retryPausedUntilMs.put(partition, System.currentTimeMillis() + processingRetryBackoffMs);
                logger.warn("ZIP processing queue is full. Pausing partition {}", partition);
            } catch (Exception e) {
                partitionBuffer.addFirst(record);
                retryPausedUntilMs.put(partition, System.currentTimeMillis() + processingRetryBackoffMs);
                logger.error("Failed to submit source record {}-{} offset {}. It will be retried.",
                        record.topic(), record.partition(), record.offset(), e);
            }
        }
    }

    private ZipProcessingTask toTask(ConsumerRecord<String, String> record) throws Exception {
        JsonNode keyNode = objectMapper.readTree(record.key());
        String serialNum = requiredText(keyNode, "SERIAL_NUM");

        JsonNode rootValue = objectMapper.readTree(record.value());
        JsonNode standardHeader = extractSection(rootValue, "STANDARD_HEADER");
        JsonNode fileLocator = extractSection(rootValue, "FILE_LOCATOR");

        String transSeq = requiredText(standardHeader, "TRANS_SEQ");
        String host = requiredText(fileLocator, "HOST");
        String fileName = requiredText(fileLocator, "FILE_NAME");
        String fileType = requiredText(fileLocator, "FILE_TYPE");
        String path = requiredText(fileLocator, "PATH");

        Path rootDir = ServiceRegistry.getZipInputDir();
        return new ZipProcessingTask(
                rootDir, serialNum, transSeq, host, fileName, fileType, path,
                keyNode, standardHeader
        );
    }

    private String requiredText(JsonNode node, String fieldName) {
        JsonNode value = node.get(fieldName);
        if (value == null || value.isNull()) {
            throw new IllegalArgumentException("Missing required field " + fieldName);
        }
        return value.asText();
    }

    private void drainCompletedRecords() {
        for (Map.Entry<TopicPartition, InFlightRecord> entry : new ArrayList<>(inFlightRecords.entrySet())) {
            TopicPartition partition = entry.getKey();
            InFlightRecord inFlightRecord = entry.getValue();
            Future<Boolean> future = inFlightRecord.future;

            if (!future.isDone()) {
                continue;
            }

            boolean success = false;
            try {
                success = Boolean.TRUE.equals(future.get());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                logger.warn("Interrupted while waiting for ZIP processing result.", e);
            } catch (ExecutionException e) {
                logger.error("ZIP processing failed.", e);
            }

            inFlightRecords.remove(partition);

            if (success) {
                if (!commitOffset(partition, inFlightRecord.record.offset() + 1)) {
                    running.set(false);
                    return;
                }
                retryPausedUntilMs.remove(partition);
            } else {
                handleProcessingFailure(partition, inFlightRecord.record);
            }
        }
    }

    private boolean commitOffset(TopicPartition partition, long nextOffset) {
        Map<TopicPartition, OffsetAndMetadata> offsets =
                Collections.singletonMap(partition, new OffsetAndMetadata(nextOffset));

        for (int attempt = 1; attempt <= commitRetries; attempt++) {
            try {
                consumer.commitSync(offsets);
                logger.info("Committed source offset {} for {}", nextOffset, partition);
                return true;
            } catch (RetriableException e) {
                logger.warn("Retriable commit failure for {} offset {}. Attempt {}/{}",
                        partition, nextOffset, attempt, commitRetries, e);
                sleepQuietly(commitRetryBackoffMs);
            } catch (CommitFailedException e) {
                logger.error("Commit failed for {} offset {}. Stopping consumer to avoid unsafe progress.",
                        partition, nextOffset, e);
                return false;
            } catch (Exception e) {
                logger.error("Unexpected commit failure for {} offset {}. Stopping consumer.",
                        partition, nextOffset, e);
                return false;
            }
        }

        logger.error("Commit failed after {} attempts for {} offset {}.", commitRetries, partition, nextOffset);
        return false;
    }

    private void handleProcessingFailure(TopicPartition partition, ConsumerRecord<String, String> record) {
        Deque<ConsumerRecord<String, String>> buffered = bufferedRecords.get(partition);
        if (buffered != null) {
            buffered.clear();
        }

        retryPausedUntilMs.put(partition, System.currentTimeMillis() + processingRetryBackoffMs);
        try {
            consumer.seek(partition, record.offset());
        } catch (Exception e) {
            logger.error("Unable to seek {} back to failed offset {}. Stopping consumer.",
                    partition, record.offset(), e);
            running.set(false);
            return;
        }

        logger.warn("Processing failed for {} offset {}. Partition paused for {} ms before retry.",
                partition, record.offset(), processingRetryBackoffMs);
    }

    private void updatePartitionPauseState() {
        Set<TopicPartition> assignment = consumer.assignment();
        Set<TopicPartition> shouldPause = new HashSet<>();

        for (TopicPartition partition : assignment) {
            if (inFlightRecords.containsKey(partition)
                    || hasBufferedRecords(partition)
                    || isRetryPaused(partition)) {
                shouldPause.add(partition);
            }
        }

        Set<TopicPartition> currentlyPaused = consumer.paused();
        Set<TopicPartition> toResume = new HashSet<>(currentlyPaused);
        toResume.removeAll(shouldPause);
        if (!toResume.isEmpty()) {
            consumer.resume(toResume);
        }

        Set<TopicPartition> toPause = new HashSet<>(shouldPause);
        toPause.removeAll(currentlyPaused);
        if (!toPause.isEmpty()) {
            consumer.pause(toPause);
        }
    }

    private boolean isRetryPaused(TopicPartition partition) {
        Long pausedUntil = retryPausedUntilMs.get(partition);
        if (pausedUntil == null) {
            return false;
        }
        if (pausedUntil <= System.currentTimeMillis()) {
            retryPausedUntilMs.remove(partition);
            return false;
        }
        return true;
    }

    private boolean hasBufferedRecords() {
        for (Deque<ConsumerRecord<String, String>> records : bufferedRecords.values()) {
            if (records != null && !records.isEmpty()) {
                return true;
            }
        }
        return false;
    }

    private boolean hasBufferedRecords(TopicPartition partition) {
        Deque<ConsumerRecord<String, String>> records = bufferedRecords.get(partition);
        return records != null && !records.isEmpty();
    }

    private void handlePartitionsRevoked(Collection<TopicPartition> partitions) {
        logger.info("Kafka partitions revoked: {}", partitions);
        waitForPartitions(partitions, rebalanceDrainTimeoutMs);
        drainCompletedRecords();

        for (TopicPartition partition : partitions) {
            bufferedRecords.remove(partition);
            retryPausedUntilMs.remove(partition);
            InFlightRecord removed = inFlightRecords.remove(partition);
            if (removed != null && !removed.future.isDone()) {
                logger.warn("Partition {} revoked with unfinished work at offset {}. Record may be retried by another consumer.",
                        partition, removed.record.offset());
            }
        }
    }

    private void waitForPartitions(Collection<TopicPartition> partitions, long timeoutMs) {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (hasInFlightFor(partitions) && System.currentTimeMillis() < deadline) {
            drainCompletedRecords();
            sleepQuietly(100);
        }
    }

    private void waitForAllInFlight(long timeoutMs) {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (!inFlightRecords.isEmpty() && System.currentTimeMillis() < deadline) {
            drainCompletedRecords();
            sleepQuietly(100);
        }
    }

    private boolean hasInFlightFor(Collection<TopicPartition> partitions) {
        for (TopicPartition partition : partitions) {
            if (inFlightRecords.containsKey(partition)) {
                return true;
            }
        }
        return false;
    }

    private JsonNode extractSection(JsonNode valueNode, String sectionName) {
        JsonNode sectionNode = valueNode.get(sectionName);
        if (sectionNode == null) {
            return valueNode;
        }
        if (sectionNode.isArray() && sectionNode.size() > 0 && sectionNode.get(0).isObject()) {
            return sectionNode.get(0);
        }
        throw new IllegalArgumentException(sectionName + " is missing or empty in composite message");
    }

    public void shutdown() {
        logger.info("Shutting down Kafka consumer...");
        running.set(false);
        try {
            consumer.wakeup();
        } catch (Exception e) {
            logger.error("Error during shutdown: ", e);
        }
    }

    private void closeResources() {
        try {
            consumer.close();
        } catch (Exception e) {
            logger.error("Error closing Kafka consumer: ", e);
        }
        try {
            zipProcessingService.close();
        } catch (Exception e) {
            logger.error("Error closing ZipProcessingService: ", e);
        }
    }

    private void sleepQuietly(long sleepMs) {
        try {
            TimeUnit.MILLISECONDS.sleep(sleepMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Associates a dispatched Kafka record with its ZIP task result.
     *
     * <p>The polling loop uses the result to decide whether to commit the source
     * offset or retry the record.</p>
     *
     * @author Rolando Salangsang
     * @since 0.3.0
     */
    private static class InFlightRecord {
        private final ConsumerRecord<String, String> record;
        private final Future<Boolean> future;

        private InFlightRecord(ConsumerRecord<String, String> record, Future<Boolean> future) {
            this.record = record;
            this.future = future;
        }
    }
}
