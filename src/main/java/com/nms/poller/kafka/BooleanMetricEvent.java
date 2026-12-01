package com.nms.poller.kafka;

import java.time.Instant;
import com.fasterxml.jackson.annotation.JsonProperty;

public record BooleanMetricEvent(
        long deviceId,
        String metricTypeCode,
        @JsonProperty("booleanValue") Boolean value,
        Instant timestamp,
        PollStatus pollStatus
) implements MetricEvent {

    public static BooleanMetricEvent success(long deviceId, String metricTypeCode, Boolean value, Instant timestamp) {
        return new BooleanMetricEvent(deviceId, metricTypeCode, value, timestamp, PollStatus.SUCCESS);
    }
}
