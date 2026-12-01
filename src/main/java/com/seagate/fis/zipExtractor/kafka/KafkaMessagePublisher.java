package com.seagate.fis.zipExtractor.kafka;


import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.slf4j.Logger;
import com.seagate.fis.zipExtractor.logging.LoggerProvider;

import java.util.Collection;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

/**
 * Publishes JSON keys and values to the target Kafka cluster.
 *
 * <p>The ZIP processing service uses send futures to wait for delivery.
 * When transactions are configured, the future completes after the
 * transaction commits.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class KafkaMessagePublisher {
    private static final Logger logger = LoggerProvider.getLogger(KafkaMessagePublisher.class);
    private final Producer<String, String> producer;
    private final boolean isTransactional;
    private boolean transactionInProgress = false;

    public KafkaMessagePublisher(Properties kafkaProps) {
        this.producer = new KafkaProducer<>(kafkaProps);
        this.isTransactional = kafkaProps.containsKey(ProducerConfig.TRANSACTIONAL_ID_CONFIG);

        if (isTransactional) {
            logger.info("Initializing transactions for producer with transactional.id={}", kafkaProps.get(ProducerConfig.TRANSACTIONAL_ID_CONFIG));
            producer.initTransactions(); // Initialize transactions
        }
    }

    public synchronized void publish(String topic, String keyJson, String valueJson) {
        try {
            publishAsync(topic, keyJson, valueJson).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Kafka publish interrupted", e);
        } catch (ExecutionException e) {
            throw new RuntimeException("Kafka publish failed", e);
        }
    }

    public CompletableFuture<RecordMetadata> publishAsync(String topic, String keyJson, String valueJson) {
        if (isTransactional) {
            return publishTransactional(topic, keyJson, valueJson);
        }

        ProducerRecord<String, String> record = new ProducerRecord<>(topic, keyJson, valueJson);
        CompletableFuture<RecordMetadata> future = new CompletableFuture<>();

        try {
            producer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    logger.error("Kafka publish failed for topic {}", topic, exception);
                    future.completeExceptionally(exception);
                    return;
                }

                logger.debug("Message sent to topic {} [partition={}, offset={}]",
                        metadata.topic(), metadata.partition(), metadata.offset());

                future.complete(metadata);
            });
        } catch (Exception e) {
            future.completeExceptionally(e);
        }

        return future;
    }

    private synchronized CompletableFuture<RecordMetadata> publishTransactional(String topic, String keyJson, String valueJson) {
        CompletableFuture<RecordMetadata> future = new CompletableFuture<>();
        try {
            if (isTransactional) {
                if (transactionInProgress) {
                    throw new IllegalStateException("Transaction already in progress");
                }
                producer.beginTransaction(); // Start a transaction
                transactionInProgress = true;
            }

            ProducerRecord<String, String> record = new ProducerRecord<>(topic, keyJson, valueJson);
            RecordMetadata metadata = producer.send(record).get();
            logger.debug("Message sent to topic {} [partition={}, offset={}]",
                    metadata.topic(), metadata.partition(), metadata.offset());

            if (isTransactional) {
                retryCommitTransaction(); // Retryable commit logic
            }
            future.complete(metadata);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            handleTransactionFailure(e);
            future.completeExceptionally(e);
        } catch (ExecutionException e) {
            handleTransactionFailure(e);
            future.completeExceptionally(e);
        } catch (Exception e) {
            handleTransactionFailure(e); // Handle transaction failure
            future.completeExceptionally(e);
        }
        return future;
    }

    private void retryCommitTransaction() {
        int retryCount = 0;
        while (retryCount < 3) { // Retry up to 3 times
            try {
                producer.commitTransaction(); // Commit the transaction
                transactionInProgress = false; // Reset transaction state
                return; // Exit if successful
            } catch (IllegalStateException e) {
                logger.error("Illegal state during commit. Retrying... Attempt {}: {}", retryCount + 1, e.getMessage(), e);
                retryCount++;
            } catch (ProducerFencedException e) {
                logger.error("Producer fenced during commit. Closing producer: {}", e.getMessage(), e);
                producer.close(); // Close the producer if fenced
                transactionInProgress = false;
                throw e;
            }
        }
        logger.error("Failed to commit transaction after retries. Aborting...");
        producer.abortTransaction(); // Abort after retries
        transactionInProgress = false;
        throw new IllegalStateException("Failed to commit Kafka transaction after retries");
    }

    private void handleTransactionFailure(Exception e) {
        if (isTransactional) {
            try {
                producer.abortTransaction(); // Abort the transaction on failure
            } catch (IllegalStateException abortException) {
                logger.error("Failed to abort transaction due to illegal state: {}", abortException.getMessage(), abortException);
            } catch (Exception abortException) {
                logger.error("Failed to abort transaction: {}", abortException.getMessage(), abortException);
            } finally {
                transactionInProgress = false; // Reset transaction state
            }
        }
        logger.error("Error during transactional publish: {}", e.getMessage(), e);
    }

    public void flush() {
        producer.flush();
    }

    public void awaitAll(Collection<CompletableFuture<RecordMetadata>> futures) {
        if (futures == null || futures.isEmpty()) {
            return;
        }

        try {
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while waiting for Kafka publish acknowledgements", e);
        } catch (ExecutionException e) {
            throw new RuntimeException("Kafka publish failed before source offset commit", e);
        }
    }

    public void close() {
        producer.close();
    }
}
