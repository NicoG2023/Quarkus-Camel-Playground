package com.acme.routes;

import com.acme.api.InboundEvent;
import com.acme.model.CanonicalEvent;
import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;

import java.time.Instant;
import java.time.format.DateTimeParseException;

public class IngestRoutes extends RouteBuilder {

    @Override
    public void configure() {

        onException(Exception.class)
            .handled(true)
            .setHeader(Exchange.HTTP_RESPONSE_CODE, constant(400))
            .setBody(simple("{\"error\":\"${exception.message}\"}"));

        from("platform-http:/events?httpMethodRestrict=POST")
            .routeId("rest-events-in")
            // platform-http pone el body como String; Jackson lo convierte al POJO
            .unmarshal().json(org.apache.camel.model.dataformat.JsonLibrary.Jackson, InboundEvent.class)

            // normalización -> CanonicalEvent
            .process(exchange -> {
                InboundEvent in = exchange.getMessage().getBody(InboundEvent.class);

                CanonicalEvent ce = new CanonicalEvent();
                ce.setEventId(in.eventId);
                ce.setEventType(in.eventType);
                ce.setCustomerId(in.customerId);
                ce.setMerchantId(in.merchantId);
                ce.setPayload(in.payload);

                // occurredAt: si viene null, usa now; si viene, parse ISO-8601
                if (in.occurredAt == null || in.occurredAt.isBlank()) {
                    ce.setOccurredAt(Instant.now());
                } else {
                    try {
                        ce.setOccurredAt(Instant.parse(in.occurredAt));
                    } catch (DateTimeParseException e) {
                        throw new IllegalArgumentException("occurredAt must be ISO-8601, e.g. 2026-03-05T12:34:56Z");
                    }
                }

                // Header para correlación/logs
                exchange.getMessage().setHeader("eventId", ce.getEventId());

                exchange.getMessage().setBody(ce);
            })

            // Logs clave: exchangeId + eventId
            .log("Ingested event exchangeId=${exchangeId} eventId=${header.eventId} body=${body}")

            // por ahora respondemos OK y devolvemos el exchangeId
            .setHeader(Exchange.HTTP_RESPONSE_CODE, constant(202))
            .setBody(simple("{\"status\":\"ACCEPTED\",\"exchangeId\":\"${exchangeId}\",\"eventId\":\"${header.eventId}\"}"));
    }
}