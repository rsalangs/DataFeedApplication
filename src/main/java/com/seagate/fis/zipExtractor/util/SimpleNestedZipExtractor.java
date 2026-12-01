package com.seagate.fis.zipExtractor.util;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import java.util.zip.ZipInputStream;

/**
 * Reads test-state rows from the first CSV in {@code TEST_TIME_BY_STATE.ZIP}.
 *
 * <p>The ZIP processing service adds the extracted {@code STATE_NAME} and
 * {@code SEQ} fields to Kafka output. Archive and CSV limits bound the
 * work performed during extraction.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class SimpleNestedZipExtractor {
    private static final int MAX_INNER_ZIP_SIZE = 50 * 1024 * 1024; // 50 MB
    private static final int MAX_CSV_LINES = 100_000;
    private static final int MAX_OUTER_ENTRIES = 1000;

    /**
     * Extracts the TEST_TIME_BY_STATE.ZIP inner ZIP from the given outer ZIP file,
     * finds the first CSV inside, and returns an ArrayNode of {SEQ, STATE_NAME}.
     */
    public static ArrayNode extractStateAndSeq(File outerZipFile) throws IOException {
        try (ZipFile zipFile = new ZipFile(outerZipFile)) {
            return extractStateAndSeq(zipFile);
        }
    }

    public static ArrayNode extractStateAndSeq(ZipFile zipFile) throws IOException {
        ObjectMapper mapper = new ObjectMapper();
        ArrayNode resultArray = mapper.createArrayNode();

        ZipEntry innerZipEntry = null;
        int entryCount = 0;
        for (ZipEntry entry : java.util.Collections.list(zipFile.entries())) {
            entryCount++;
            if (entryCount > MAX_OUTER_ENTRIES) {
                throw new IOException("Too many entries in outer ZIP, possible corrupt or huge file.");
            }
            if (!entry.isDirectory() && entry.getName().equalsIgnoreCase("TEST_TIME_BY_STATE.ZIP")) {
                innerZipEntry = entry;
                break;
            }
        }
        if (innerZipEntry == null) {
            throw new IOException("TEST_TIME_BY_STATE.ZIP not found in outer ZIP.");
        }

        // 2. Read inner ZIP entry into memory
        int innerZipSize = (int) innerZipEntry.getSize();
        if (innerZipSize < 0 || innerZipSize > MAX_INNER_ZIP_SIZE) {
            throw new IOException("Inner ZIP size invalid or too large: " + innerZipSize);
        }
        byte[] innerZipBytes;
        try (InputStream is = zipFile.getInputStream(innerZipEntry);
             ByteArrayOutputStream baos = new ByteArrayOutputStream()) {
            byte[] buffer = new byte[8192];
            int totalRead = 0, len;
            while ((len = is.read(buffer)) != -1) {
                totalRead += len;
                if (totalRead > MAX_INNER_ZIP_SIZE) {
                    throw new IOException("Inner ZIP too large (" + totalRead + " bytes)");
                }
                baos.write(buffer, 0, len);
            }
            innerZipBytes = baos.toByteArray();
        }

        // 3. Open inner ZIP and find first CSV
        boolean csvFound = false;
        try (ZipInputStream innerZip = new ZipInputStream(new ByteArrayInputStream(innerZipBytes))) {
            ZipEntry csvEntry;
            while ((csvEntry = innerZip.getNextEntry()) != null) {
                if (!csvEntry.isDirectory() && csvEntry.getName().toLowerCase().endsWith(".csv")) {
                    csvFound = true;
                    // 4. Parse CSV for SEQ and STATE_NAME
                    try (BufferedReader reader = new BufferedReader(new InputStreamReader(innerZip, StandardCharsets.UTF_8))) {
                        String headerLine = null;
                        // Skip metadata/empty lines
                        while ((headerLine = reader.readLine()) != null) {
                            if (!headerLine.trim().isEmpty() && !headerLine.startsWith("::")) break;
                        }
                        if (headerLine == null) break;

                        String[] headers = headerLine.split(",");
                        int stateIdx = -1, seqIdx = -1;
                        for (int i = 0; i < headers.length; i++) {
                            String h = headers[i].trim();
                            if (h.equalsIgnoreCase("STATE_NAME")) stateIdx = i;
                            if (h.equalsIgnoreCase("SEQ")) seqIdx = i;
                        }
                        if (stateIdx == -1 || seqIdx == -1) {
                            throw new IOException("Required columns not found in CSV.");
                        }
                        // Skip data type row
                        reader.readLine();

                        String line;
                        int lineCount = 0;
                        while ((line = reader.readLine()) != null) {
                            if (++lineCount > MAX_CSV_LINES) {
                                throw new IOException("CSV too large, exceeded " + MAX_CSV_LINES + " lines");
                            }
                            if (line.trim().isEmpty() || line.startsWith("::")) continue;
                            String[] values = line.split(",", -1);
                            if (values.length > Math.max(stateIdx, seqIdx)) {
                                ObjectNode node = mapper.createObjectNode();
                                node.put("STATE_NAME", values[stateIdx].trim());
                                node.put("SEQ", values[seqIdx].trim());
                                resultArray.add(node);
                            }
                        }
                    }
                    break; // Only process first CSV
                }
            }
        }
        if (!csvFound) {
            throw new IOException("No CSV file found in TEST_TIME_BY_STATE.ZIP.");
        }
        return resultArray;
    }
}
