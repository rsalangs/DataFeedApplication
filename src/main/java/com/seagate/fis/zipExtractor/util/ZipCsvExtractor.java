package com.seagate.fis.zipExtractor.util;


import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.*;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;


/**
 * Extracts test-state rows from CSV entries in {@code TEST_TIME_BY_STATE.ZIP}.
 *
 * <p>Reads through the outer ZIP as a stream and returns the {@code STATE_NAME}
 * and {@code SEQ} columns as a JSON array.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class ZipCsvExtractor {

    public static ArrayNode extractStateAndSeqFromNestedZip(File outerZipFile) throws IOException {
        ObjectMapper mapper = new ObjectMapper();
        ArrayNode resultArray = mapper.createArrayNode();

        try (ZipInputStream outerZipStream = new ZipInputStream(new FileInputStream(outerZipFile))) {
            ZipEntry outerEntry;

            // Step 1: Find the inner zip file
            while ((outerEntry = outerZipStream.getNextEntry()) != null) {
                if (outerEntry.getName().equalsIgnoreCase("TEST_TIME_BY_STATE.ZIP")) {

                    // Step 2: Read the inner zip from the outer zip stream
                    ByteArrayOutputStream baos = new ByteArrayOutputStream();
                    byte[] buffer = new byte[4096];
                    int len;
                    while ((len = outerZipStream.read(buffer)) > 0) {
                        baos.write(buffer, 0, len);
                    }

                    // Step 3: Process the inner zip
                    try (ZipInputStream innerZipStream = new ZipInputStream(new ByteArrayInputStream(baos.toByteArray()))) {
                        ZipEntry innerEntry;

                        while ((innerEntry = innerZipStream.getNextEntry()) != null) {
                            if (!innerEntry.isDirectory() && innerEntry.getName().endsWith(".csv")) {
                                BufferedReader reader = new BufferedReader(new InputStreamReader(innerZipStream));
                                String headerLine = reader.readLine();
                                if (headerLine == null) continue;

                                String[] headers = headerLine.split(",");
                                int stateIndex = -1, seqIndex = -1;

                                for (int i = 0; i < headers.length; i++) {
                                    if (headers[i].trim().equalsIgnoreCase("STATE_NAME")) stateIndex = i;
                                    if (headers[i].trim().equalsIgnoreCase("SEQ")) seqIndex = i;
                                }

                                if (stateIndex == -1 || seqIndex == -1) {
                                    throw new IOException("Required columns not found in CSV.");
                                }

                                String line;
                                while ((line = reader.readLine()) != null) {
                                    String[] values = line.split(",");
                                    if (values.length > Math.max(stateIndex, seqIndex)) {
                                        ObjectNode node = mapper.createObjectNode();
                                        node.put("STATE_NAME", values[stateIndex].trim());
                                        node.put("SEQ", values[seqIndex].trim());
                                        resultArray.add(node);
                                    }
                                }
                            }
                        }
                    }
                    break; // No need to continue after processing the target inner zip
                }
            }
        }

        return resultArray;
    }
}

