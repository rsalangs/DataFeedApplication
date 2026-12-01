package com.seagate.fis.zipExtractor.kafka;

import org.json.JSONObject;

import java.io.FileOutputStream;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Reassembles Base64-encoded ZIP payloads from Kafka message chunks.
 *
 * <p>The test harness passes in JSON records. Chunks are grouped by message ID
 * and joined in index order before the decoded ZIP is written to disk.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class KafkaChunkConsumer {
    private final Map<String, List<String>> chunkBuffer = new ConcurrentHashMap<>();
    private final Map<String, Integer> chunkCountMap = new ConcurrentHashMap<>();

    public void handleChunk_org(String chunkJson) throws IOException {
        JSONObject chunk = new JSONObject(chunkJson);
        String messageId = chunk.getString("MESSAGE_ID");
        int chunkIndex = chunk.getInt("CHUNK_INDEX");
        int totalChunks = chunk.getInt("TOTAL_CHUNKS");
        String payload = chunk.getString("PARAMETRIC_BASE64_DATA");

        chunkBuffer.computeIfAbsent(messageId, k -> new ArrayList<>(Collections.nCopies(totalChunks, null)));
        chunkBuffer.get(messageId).set(chunkIndex, payload);
        chunkCountMap.put(messageId, chunkCountMap.getOrDefault(messageId, 0) + 1);

        if (chunkCountMap.get(messageId) == totalChunks) {
            StringBuilder fullMessage = new StringBuilder();
            for (String part : chunkBuffer.get(messageId)) {
                fullMessage.append(part);
            }
            byte[] zipBytes = Base64.getDecoder().decode(fullMessage.toString());
            writeToFile(zipBytes, "output_chunked_" + messageId + ".zip");
            chunkBuffer.remove(messageId);
            chunkCountMap.remove(messageId);
        }
    }
    public void handleChunk(String chunkJson) throws IOException {
        JSONObject chunk = new JSONObject(chunkJson);
        String messageId = chunk.getString("MESSAGE_ID");
        int chunkIndex = chunk.getInt("CHUNK_INDEX");
        int totalChunks = chunk.getInt("TOTAL_CHUNKS");
        String payload = chunk.getString("PARAMETRIC_BASE64_DATA");

        chunkBuffer.computeIfAbsent(messageId, k -> new ArrayList<>(Collections.nCopies(totalChunks, null)));

        //chunkBuffer.get(messageId).set(chunkIndex, payload);
        //chunkCountMap.put(messageId, chunkCountMap.getOrDefault(messageId, 0) + 1);
        if (chunkIndex >= 0 && chunkIndex < totalChunks) {
            List<String> chunks = chunkBuffer.get(messageId);
            if (chunks.get(chunkIndex) == null) { // Only update if the chunk is not already set
                chunks.set(chunkIndex, payload);
                chunkCountMap.put(messageId, chunkCountMap.getOrDefault(messageId, 0) + 1);
            }

            if (chunkCountMap.get(messageId) == totalChunks) {
                StringBuilder fullMessage = new StringBuilder();
                for (String part : chunks) {
                    fullMessage.append(part);
                }
                byte[] zipBytes = Base64.getDecoder().decode(fullMessage.toString());
                writeToFile(zipBytes, "output_chunked_" + messageId + ".zip");
                chunkBuffer.remove(messageId);
                chunkCountMap.remove(messageId);
            }
        } else {
            System.err.println("Invalid CHUNK_INDEX for message ID: " + messageId);
        }
    }

    private void writeToFile(byte[] data, String fileName) throws IOException {
        try (FileOutputStream fos = new FileOutputStream(fileName)) {
            fos.write(data);
        }
    }
}
