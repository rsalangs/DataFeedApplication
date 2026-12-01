package com.seagate.fis.zipExtractor.util;

import com.seagate.fis.zipExtractor.logging.LoggerProvider;
import org.slf4j.Logger;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

/**
 * Extracts CSV entries from a ZIP stream into a test-specific directory.
 *
 * <p>Prepends serial and UUID columns to preserve source identifiers
 * in the exported results.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class CsvFileWriter {
    private static final Logger logger = LoggerProvider.getLogger(CsvFileWriter.class);

    /**
     * Extracts CSV files from a ZIP stream and writes them to disk.
     * Each row will be prepended with serial and UUID.
     * The header starts with {@code serial,uuid}, followed by the original columns.
     */
    public static void extractAndWriteCsvFiles(InputStream zipStream, Path outputDir, String testName,
                                               String serial, String uuid) {
        Path testDir = outputDir.resolve(testName);
        try {
            Files.createDirectories(testDir);
            try (ZipInputStream zis = new ZipInputStream(zipStream, StandardCharsets.UTF_8)) {
                ZipEntry entry;
                while ((entry = zis.getNextEntry()) != null) {
                    if (!entry.isDirectory() && entry.getName().endsWith(".csv")) {
                        Path csvPath = testDir.resolve(Paths.get(entry.getName()).getFileName());
                        try (BufferedReader reader = new BufferedReader(new InputStreamReader(zis, StandardCharsets.UTF_8));
                             BufferedWriter writer = Files.newBufferedWriter(csvPath, StandardCharsets.UTF_8)) {

                            String headerLine = reader.readLine();
                            if (headerLine != null) {
                                // Write modified header
                                writer.write(String.format("serial,uuid,%s%n", headerLine));
                            }

                            String line;
                            while ((line = reader.readLine()) != null) {
                                String modified = String.format("%s,%s,%s%n", serial, uuid, line);
                                writer.write(modified);
                            }

                            logger.info("Wrote CSV file with header and serial+UUID: {}", csvPath);
                        }
                    }
                }
            }
        } catch (IOException e) {
            logger.error("Failed to extract/write CSV files for test '{}'", testName, e);
        }
    }
}




