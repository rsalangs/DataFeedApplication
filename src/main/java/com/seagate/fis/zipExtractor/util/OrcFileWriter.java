package com.seagate.fis.zipExtractor.util;

import com.seagate.fis.zipExtractor.logging.LoggerProvider;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.orc.TypeDescription;
import org.apache.orc.Writer;
import org.apache.orc.OrcFile;

import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector;


import org.slf4j.Logger;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Scanner;

/**
 * Converts parametric CSV rows into an ORC file for a single test.
 *
 * <p>Writes the serial number, UUID, and first three parameter fields
 * to a fixed schema using vectorized ORC batches.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class OrcFileWriter {
    private static final Logger logger = LoggerProvider.getLogger(OrcFileWriter.class);

    public static void writeCsvToOrc(InputStream csvStream, java.nio.file.Path outputDir,
                                     String testName, String serial, String uuid) {
        try {
            Files.createDirectories(outputDir);
            Path orcPath = new Path(outputDir.resolve(testName + ".orc").toString());

            Configuration conf = new Configuration();
            TypeDescription schema = TypeDescription.fromString("struct<serial:string,uuid:string,param1:string,param2:string,param3:string>");
            Writer writer = OrcFile.createWriter(orcPath, OrcFile.writerOptions(conf).setSchema(schema));

            VectorizedRowBatch batch = schema.createRowBatch();
            BytesColumnVector serialCol = (BytesColumnVector) batch.cols[0];
            BytesColumnVector uuidCol = (BytesColumnVector) batch.cols[1];
            BytesColumnVector param1Col = (BytesColumnVector) batch.cols[2];
            BytesColumnVector param2Col = (BytesColumnVector) batch.cols[3];
            BytesColumnVector param3Col = (BytesColumnVector) batch.cols[4];

            try (Scanner scanner = new Scanner(csvStream, StandardCharsets.UTF_8)) {
                if (scanner.hasNextLine()) scanner.nextLine(); // skip header

                while (scanner.hasNextLine()) {
                    String line = scanner.nextLine();
                    String[] parts = line.split(",", -1);
                    if (parts.length < 3) continue;

                    int row = batch.size++;
                    serialCol.setVal(row, serial.getBytes(StandardCharsets.UTF_8));
                    uuidCol.setVal(row, uuid.getBytes(StandardCharsets.UTF_8));
                    param1Col.setVal(row, parts[0].getBytes(StandardCharsets.UTF_8));
                    param2Col.setVal(row, parts[1].getBytes(StandardCharsets.UTF_8));
                    param3Col.setVal(row, parts[2].getBytes(StandardCharsets.UTF_8));

                    if (batch.size == batch.getMaxSize()) {
                        writer.addRowBatch(batch);
                        batch.reset();
                    }
                }

                if (batch.size > 0) {
                    writer.addRowBatch(batch);
                    batch.reset();
                }
            }

            writer.close();
            logger.info("ORC file written: {}", orcPath);
        } catch (Exception e) {
            logger.error("Failed to write ORC file for test '{}'", testName, e);
        }
    }
}