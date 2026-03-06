package com.acme.api;

import java.util.Map;

public class InboundEvent {
    public String eventId;
    public String eventType;
    public String occurredAt;
    public String customerId;
    public String merchantId;
    public Map<String, Object> payload;
}