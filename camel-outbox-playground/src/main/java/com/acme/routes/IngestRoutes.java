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

        // Global error handler for this route builder.
        // If any exception occurs in the pipeline, we:
        // 1. Mark it as handled
        // 2. Return HTTP 400
        // 3. Return a JSON error message
        onException(Exception.class)
            .handled(true)
            .setHeader(Exchange.HTTP_RESPONSE_CODE, constant(400))
            .setBody(simple("{\"error\":\"${exception.message}\"}"));


        // REST INBOUND ROUTE
        //
        // Receives HTTP POST requests at /events.
        // The body is expected to be JSON representing an InboundEvent.
        //
        // Steps:
        // 1. Receive HTTP request
        // 2. Convert JSON -> InboundEvent using Jackson
        // 3. Forward the event to the common ingestion pipeline
        // 4. Return a 202 Accepted response
        from("platform-http:/events?httpMethodRestrict=POST")
            .routeId("rest-events-in")

            // Convert incoming JSON payload into the InboundEvent POJO
            .unmarshal().json(org.apache.camel.model.dataformat.JsonLibrary.Jackson, InboundEvent.class)

            // Send the message to the shared ingestion pipeline
            .to("direct:ingest")

            // HTTP response returned to the client
            .setHeader(Exchange.HTTP_RESPONSE_CODE, constant(202))
            .setBody(simple("{\"status\":\"ACCEPTED\",\"exchangeId\":\"${exchangeId}\",\"eventId\":\"${header.eventId}\"}"));


        // KAFKA INBOUND ROUTE
        //
        // Consumes events from Kafka topic events.in.
        //
        // Steps:
        // 1. Read message from Kafka
        // 2. Convert body to String (Kafka payload may arrive as byte[])
        // 3. Deserialize JSON -> InboundEvent
        // 4. Forward to the SAME ingestion pipeline as REST
        from("kafka:{{app.topic.in}}?brokers={{app.kafka.bootstrap}}")
            .routeId("kafka-events-in")

            // Ensure body is String before JSON parsing
            .convertBodyTo(String.class)

            // Convert JSON payload into InboundEvent POJO
            .unmarshal().json(org.apache.camel.model.dataformat.JsonLibrary.Jackson, InboundEvent.class)

            // Forward to shared pipeline
            .to("direct:ingest");


        // COMMON INGESTION PIPELINE
        //
        // This route centralizes the processing logic so both
        // REST and Kafka messages follow the same flow.
        //
        // Responsibilities:
        // - Normalize incoming data
        // - Convert InboundEvent -> CanonicalEvent
        // - Populate tracing headers
        // - Log ingestion event
        from("direct:ingest")
            .routeId("ingest-pipeline")

            .process(exchange -> {

                // Extract the parsed inbound event
                InboundEvent in = exchange.getMessage().getBody(InboundEvent.class);

                // Create the canonical representation used internally
                CanonicalEvent ce = new CanonicalEvent();
                ce.setEventId(in.eventId);
                ce.setEventType(in.eventType);
                ce.setCustomerId(in.customerId);
                ce.setMerchantId(in.merchantId);
                ce.setPayload(in.payload);

                // Normalize occurredAt field:
                // If missing -> use current timestamp
                // If provided -> parse ISO-8601 timestamp
                if(in.occurredAt == null || in.occurredAt.isBlank()){
                    ce.setOccurredAt(Instant.now());
                } else {
                    try{
                        ce.setOccurredAt(Instant.parse(in.occurredAt));
                    } catch (DateTimeParseException e) {
                        throw new IllegalArgumentException(
                            "ocurredAt must be ISO-8601, e.g. 2026-03-05T12:34:56Z"
                        );
                    }
                }

                // Store eventId in a header so it is easily accessible
                // throughout the Camel exchange (for logging, tracing, etc.)
                exchange.getMessage().setHeader("eventId", ce.getEventId());

                // Correlation ID propagation:
                // If a correlationId header already exists, keep it.
                // Otherwise, use eventId as the correlationId.
                Object corr = exchange.getMessage().getHeader("correlationId");
                if(corr == null || corr.toString().isBlank()){
                    exchange.getMessage().setHeader("correlationId", ce.getEventId());
                }

                // Replace body with the canonical event
                exchange.getMessage().setBody(ce);
            })

            // Final ingestion log including tracing identifiers
            .log("Ingested event exchangeId=${exchangeId} correlationId=${header.correlationId} eventId=${header.eventId} body=${body}");
    }
}