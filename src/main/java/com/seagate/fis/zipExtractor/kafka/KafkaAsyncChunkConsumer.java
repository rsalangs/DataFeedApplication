package com.seagate.fis.zipExtractor.kafka;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/*
public class KafkaChunkConsumer
{
    private final Map<String, List<byte[]>> chunkStorage = new ConcurrentHashMap<>();
    private final Map<String, Integer> chunkCount = new ConcurrentHashMap<>();

    public synchronized void processChunk(String fileId, int chunkIndex, int totalChunks, byte[] chunkData) {
        chunkStorage.computeIfAbsent(fileId, k -> new ArrayList<>(Collections.nCopies(totalChunks, null)));
        chunkStorage.get(fileId).set(chunkIndex, chunkData);
        chunkCount.put(fileId, chunkCount.getOrDefault(fileId, 0) + 1);

        if (chunkCount.get(fileId) == totalChunks) {
            byte[] reassembledFile = reassembleFile(fileId, totalChunks);
            handleReassembledFile(fileId, reassembledFile);
        }
    }

    private byte[] reassembleFile(String fileId, int totalChunks) {
        List<byte[]> chunks = chunkStorage.get(fileId);
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();

        try {
            for (int i = 0; i < totalChunks; i++) {
                outputStream.write(chunks.get(i));
            }
        } catch (IOException e) {
            throw new RuntimeException("Error reassembling file: " + fileId, e);
        }

        chunkStorage.remove(fileId);
        chunkCount.remove(fileId);
        return outputStream.toByteArray();
    }

    private void handleReassembledFile(String fileId, byte[] fileData) {
        // Process the reassembled file (e.g., save to disk, process further, etc.)
        System.out.println("File reassembled: " + fileId + ", Size: " + fileData.length);
    }
}*/
import org.json.JSONObject;

import java.util.concurrent.*;

/**
 * Reassembles JSON message chunks by message ID and chunk index.
 *
 * <p>Prints the reconstructed payload when the expected chunk count is reached.
 * A scheduled cleanup clears all pending assemblies every ten minutes.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class KafkaAsyncChunkConsumer {
    private final Map<String, List<String>> chunkBuffer = new ConcurrentHashMap<>();
    private final Map<String, Integer> chunkCountMap = new ConcurrentHashMap<>();
    private final ScheduledExecutorService cleanupExecutor = Executors.newScheduledThreadPool(1);

    public KafkaAsyncChunkConsumer() {
        // Periodic cleanup for stale messages
        cleanupExecutor.scheduleAtFixedRate(() -> {
            chunkBuffer.clear();
            chunkCountMap.clear();
        }, 10, 10, TimeUnit.MINUTES);
    }

    public void handleChunk(String chunkJson) {
        JSONObject chunk = new JSONObject(chunkJson);
        String messageId = chunk.getString("message_id");//"messageId");
        int chunkIndex = chunk.getInt("chunkIndex");
        int totalChunks = chunk.getInt("totalChunks");
        String payload = chunk.getString("payload");

        chunkBuffer.computeIfAbsent(messageId, k -> new ArrayList<>(Collections.nCopies(totalChunks, null)));
        chunkBuffer.get(messageId).set(chunkIndex, payload);
        chunkCountMap.put(messageId, chunkCountMap.getOrDefault(messageId, 0) + 1);

        if (chunkCountMap.get(messageId) == totalChunks) {
            StringBuilder fullMessage = new StringBuilder();
            for (String part : chunkBuffer.get(messageId)) {
                fullMessage.append(part);
            }
            processFullMessage(fullMessage.toString());
            chunkBuffer.remove(messageId);
            chunkCountMap.remove(messageId);
        }
    }

    private void processFullMessage(String message) {
        // Replace with your actual message processing logic
        System.out.println("Reassembled message: " + message);
    }
}
