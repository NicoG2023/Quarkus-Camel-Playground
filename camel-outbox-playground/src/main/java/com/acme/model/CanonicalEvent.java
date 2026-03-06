package com.acme.model;

import java.time.Instant;
import java.util.Map;

public class CanonicalEvent {
    private String eventId;
    private String eventType;
    private Instant occurredAt;
    private String customerId;
    private String merchantId;
    private Map<String, Object> payload;

    public String getEventId() { return eventId; }
    public void setEventId(String eventId) { this.eventId = eventId; }

    public String getEventType() { return eventType; }
    public void setEventType(String eventType) { this.eventType = eventType; }

    public Instant getOccurredAt() { return occurredAt; }
    public void setOccurredAt(Instant occurredAt) { this.occurredAt = occurredAt; }

    public String getCustomerId() { return customerId; }
    public void setCustomerId(String customerId) { this.customerId = customerId; }

    public String getMerchantId() { return merchantId; }
    public void setMerchantId(String merchantId) { this.merchantId = merchantId; }

    public Map<String, Object> getPayload() { return payload; }
    public void setPayload(Map<String, Object> payload) { this.payload = payload; }

    @Override
    public String toString() {
        return "CanonicalEvent{" +
            "eventId='" + eventId + '\'' +
            ", eventType='" + eventType + '\'' +
            ", occurredAt=" + occurredAt +
            ", customerId='" + customerId + '\'' +
            ", merchantId='" + merchantId + '\'' +
            '}';
    }
}