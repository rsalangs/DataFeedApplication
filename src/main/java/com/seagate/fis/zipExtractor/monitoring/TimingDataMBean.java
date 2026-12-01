package com.seagate.fis.zipExtractor.monitoring;

import java.util.Map;

/**
 * Defines the JMX interface for ZIP processing timings.
 *
 * <p>Exposes recorded durations by key and provides an operation to update them.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public interface TimingDataMBean {
    Map<String, Long> getTimingData();
    void recordTiming(String parametricZipName, long elapsedTime);
}