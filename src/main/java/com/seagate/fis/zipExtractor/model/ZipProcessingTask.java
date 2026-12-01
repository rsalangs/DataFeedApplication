package com.seagate.fis.zipExtractor.model;

import java.nio.file.Path;
import com.fasterxml.jackson.databind.JsonNode;

/**
 * Carries the file location and Kafka metadata for one results ZIP.
 *
 * <p>The consumer hands this task to the ZIP processing service, which
 * uses the locator to find the archive and the message metadata to
 * construct downstream records.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class ZipProcessingTask {
    private final Path rootDir;
    private final String serial;
    private final String tseq;
    private final String host;
    private final String fileName;
    private final String fileType;
    private final String path;
    private final JsonNode keyNode;
    private final JsonNode valueNode;

    public ZipProcessingTask(Path rootDir, String serial, String tseq, String host,
                             String fileName, String fileType, String path,
                             JsonNode keyNode, JsonNode valueNode) {
        this.rootDir = rootDir;
        this.serial = serial;
        this.tseq = tseq;
        this.host = host;
        this.fileName = fileName;
        this.fileType = fileType;
        this.path = path;
        this.keyNode = keyNode;
        this.valueNode = valueNode;
    }

    // Getters for all fields
    public Path getRootDir() { return rootDir; }
    public String getSerial() { return serial; }
    public String getTSeq() { return tseq; }
    public String getHost() { return host; }
    public String getFileName() { return fileName; }
    public String getFileType() { return fileType; }
    public String getPath() { return path; }
    public JsonNode getKeyNode() { return keyNode; }
    public JsonNode getValueNode() { return valueNode; }
}


