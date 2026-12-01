package com.nms.poller.emulator;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.time.Instant;

@JsonIgnoreProperties(ignoreUnknown = true)
record EmulatorReading(String metricType, Object value, Instant timestamp) {
    MetricSample toSample() {
        if (value instanceof Number n) return new DoubleSample(metricType, n.doubleValue(), timestamp);
        if (value instanceof Boolean b) return new BooleanSample(metricType, b, timestamp);
        if (value instanceof String s) return new StringSample(metricType, s, timestamp);
        throw new IllegalArgumentException("Unsupported value for metric " + metricType);
    }
}
