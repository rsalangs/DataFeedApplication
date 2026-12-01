package com.seagate.fis.zipExtractor.monitoring;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Stores the latest processing duration for each recorded ZIP or chunk key.
 *
 * <p>The ZIP processing service registers this implementation as a JMX
 * MBean and records timings from its worker threads.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class TimingData implements TimingDataMBean {
    private final Map<String, Long> timingData = new ConcurrentHashMap<>();

    @Override
    public Map<String, Long> getTimingData() {
        return timingData;
    }

    @Override
    public void recordTiming(String parametricZipName, long elapsedTime) {
        timingData.put(parametricZipName, elapsedTime);
    }
}
