package com.seagate.fis.zipExtractor.util;

import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Provides a shared Jackson object mapper for application JSON.
 *
 * <p>The ZIP processing service reuses it to build and serialize Kafka
 * payloads and processing issue records.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class ObjectMapperProvider {
    private static final ObjectMapper mapper = new ObjectMapper();

    private ObjectMapperProvider() {
        // Private constructor to prevent instantiation
    }

    public static ObjectMapper getMapper() {
        return mapper;
    }
}
