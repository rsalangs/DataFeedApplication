package com.seagate.fis.zipExtractor.util;

import com.seagate.fis.zipExtractor.logging.LoggerProvider;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.orc.OrcFile;
import org.apache.orc.TypeDescription;
import org.apache.orc.Writer;
import org.slf4j.Logger;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.zip.GZIPOutputStream;

/**
 * Batches parametric rows by serial number, UUID, and test name.
 *
 * <p>Rows belonging to the same grouping are buffered together and flushed
 * when the configured row limit is reached or after a period of inactivity.
 * This preserves the grouping of related parametric data while supporting
 * efficient batch processing.</p>
 *
 * <p>Supports CSV output with optional gzip compression and Apache ORC
 * output.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */

public class ParametricDataBuffer {
    private static final Logger logger = LoggerProvider.getLogger(ParametricDataBuffer.class);

    private final boolean writeCsv;
    private final boolean writeOrc;
    private final boolean gzipCsv;
    private final int rowLimit;
    private final int timeoutSeconds;
    private final Path outputDir;
    private final ScheduledExecutorService scheduler;
    private final Map<String, BufferState> buffers = new ConcurrentHashMap<>();

    public ParametricDataBuffer(Path outputDir, int rowLimit, int timeoutSeconds,
                                boolean writeCsv, boolean writeOrc, boolean gzipCsv) {
        this.outputDir = outputDir;
        this.rowLimit = rowLimit;
        this.timeoutSeconds = timeoutSeconds;
        this.writeCsv = writeCsv;
        this.writeOrc = writeOrc;
        this.gzipCsv = gzipCsv;
        this.scheduler = Executors.newScheduledThreadPool(1);
        this.scheduler.scheduleAtFixedRate(this::flushExpiredBuffers, timeoutSeconds, timeoutSeconds, TimeUnit.SECONDS);
    }

    public void appendRow(String serial, String uuid, String testName, String header, String row) {
        String key = serial + "|" + uuid + "|" + testName;
        BufferState buffer = buffers.computeIfAbsent(key, k -> new BufferState(serial, uuid, testName, header));
        buffer.rows.add(row);
        buffer.lastUpdated = Instant.now();

        if (buffer.rows.size() >= rowLimit && buffer.isComplete()) {
            flushBuffer(key, buffer);
        }
    }

    private void flushExpiredBuffers() {
        Instant now = Instant.now();
        for (Map.Entry<String, BufferState> entry : buffers.entrySet()) {
            BufferState buffer = entry.getValue();
            long age = Duration.between(buffer.lastUpdated, now).getSeconds();
            if (age >= timeoutSeconds && buffer.isComplete()) {
                flushBuffer(entry.getKey(), buffer);
            }
        }
    }

    private void flushBuffer(String key, BufferState buffer) {
        try {
            Path testDir = outputDir.resolve(buffer.testName);
            Files.createDirectories(testDir);
            String baseName = buffer.serial + "_" + buffer.uuid + "_" + System.currentTimeMillis();

            // CSV output
            if (writeCsv) {
                Path csvPath = testDir.resolve(baseName + ".csv" + (gzipCsv ? ".gz" : ""));
                try (OutputStream out = gzipCsv
                        ? new GZIPOutputStream(Files.newOutputStream(csvPath))
                        : Files.newOutputStream(csvPath);
                     BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(out, StandardCharsets.UTF_8))) {

                    writer.write("serial,uuid," + buffer.header + "\n");
                    for (String row : buffer.rows) {
                        writer.write(String.format("%s,%s,%s%n", buffer.serial, buffer.uuid, row));
                    }
                }
                logger.info("✅ CSV file written: {}", csvPath);
            }

            // ORC output
            if (writeOrc) {
//                Path orcPath = new Path(testDir.resolve(baseName + ".orc").toString());
                org.apache.hadoop.fs.Path orcPath = new org.apache.hadoop.fs.Path(testDir.resolve(
                        baseName + ".orc").toString());

                Configuration conf = new Configuration();
                TypeDescription schema = TypeDescription.fromString("struct<serial:string,uuid:string,param1:string,param2:string,param3:string>");
                Writer writer = OrcFile.createWriter(orcPath, OrcFile.writerOptions(conf).setSchema(schema));
                VectorizedRowBatch batch = schema.createRowBatch();
                BytesColumnVector serialCol = (BytesColumnVector) batch.cols[0];
                BytesColumnVector uuidCol = (BytesColumnVector) batch.cols[1];
                BytesColumnVector param1Col = (BytesColumnVector) batch.cols[2];
                BytesColumnVector param2Col = (BytesColumnVector) batch.cols[3];
                BytesColumnVector param3Col = (BytesColumnVector) batch.cols[4];

                for (String row : buffer.rows) {
                    String[] parts = row.split(",", -1);
                    if (parts.length < 3) continue;

                    int r = batch.size++;
                    serialCol.setVal(r, buffer.serial.getBytes());
                    uuidCol.setVal(r, buffer.uuid.getBytes());
                    param1Col.setVal(r, parts[0].getBytes());
                    param2Col.setVal(r, parts[1].getBytes());
                    param3Col.setVal(r, parts[2].getBytes());

                    if (batch.size == batch.getMaxSize()) {
                        writer.addRowBatch(batch);
                        batch.reset();
                    }
                }

                if (batch.size > 0) {
                    writer.addRowBatch(batch);
                    batch.reset();
                }

                writer.close();
                logger.info("ORC file written: {}", orcPath);
            }

        } catch (IOException e) {
            logger.error("Failed to flush buffer for key {}", key, e);
        } finally {
            buffers.remove(key);
        }
    }

    public void shutdown() {
        scheduler.shutdown();
    }

    /**
     * Holds pending rows and output metadata for one parametric test batch.
     *
     * <p>Tracks the last update so the scheduled flush can find inactive batches.</p>
     *
     * @author Rolando Salangsang
     * @since 0.3.0
     */
    private static class BufferState {
        final String serial;
        final String uuid;
        final String testName;
        final String header;
        final List<String> rows = new ArrayList<>();
        Instant lastUpdated = Instant.now();

        BufferState(String serial, String uuid, String testName, String header) {
            this.serial = serial;
            this.uuid = uuid;
            this.testName = testName;
            this.header = header;
        }

        boolean isComplete() {
            return !rows.isEmpty();
        }
    }
}



