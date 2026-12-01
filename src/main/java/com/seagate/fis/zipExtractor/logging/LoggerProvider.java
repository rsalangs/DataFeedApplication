package com.seagate.fis.zipExtractor.logging;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/*public class LoggerProvider {
    public static Logger getLogger(Class<?> clazz) {
        return LoggerFactory.getLogger(clazz);
    }

    public static Logger getLogger(String name) {
        return LoggerFactory.getLogger(name);
    }
}*/

/**
 * Provides SLF4J loggers by class or by name.
 *
 * <p>Application components use this entry point to obtain loggers from
 * the configured SLF4J backend.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class LoggerProvider {

    public static Logger getLogger(Class<?> clazz) {
        return LoggerFactory.getLogger(clazz);
    }

    public static Logger getLogger(String name) {
        return LoggerFactory.getLogger(name);
    }
}
