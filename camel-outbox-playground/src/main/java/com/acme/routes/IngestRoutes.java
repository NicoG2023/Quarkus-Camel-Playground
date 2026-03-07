package com.acme.routes;

import com.acme.api.InboundEvent;
import com.acme.model.CanonicalEvent;
import com.acme.validation.EventSemanticValidator;
import com.acme.validation.SemanticValidationException;
import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.jackson.JacksonDataFormat;

import java.time.Instant;
import java.time.format.DateTimeParseException;

public class IngestRoutes extends RouteBuilder {

    @Override
    public void configure() {

        // Reusable Jackson data format to deserialize JSON payloads
        // into the InboundEvent POJO.
        JacksonDataFormat inboundEventJson = new JacksonDataFormat(InboundEvent.class);

        // EXCEPTION HANDLER FOR SYNTAX / GENERIC ERRORS
        //
        // This handler is meant for parsing errors or generic failures
        // that are NOT semantic validation errors.
        //
        // Examples:
        // - Invalid JSON
        // - Malformed timestamp string
        // - Unexpected runtime exceptions during normalization
        //
        // Behavior:
        // - If the source is REST, return HTTP 400
        // - Otherwise, for Kafka, publish a compact error payload
        //   to the invalid topic
        //
        onException(Exception.class)
            .onWhen(simple("${exception.class} != 'com.acme.validation.SemanticValidationException'"))
            .handled(true)
            .setHeader("validationStage", constant("SYNTAX"))
            .setHeader("errorMessage", simple("${exception.message}"))
            .choice()
                .when(header("source").isEqualTo("REST"))
                    .setHeader(Exchange.HTTP_RESPONSE_CODE, constant(400))
                    .setBody(simple("{\"error\":\"${header.errorMessage}\",\"stage\":\"SYNTAX\"}"))
                .otherwise()
                    .log("Invalid JSON or syntax error from ${header.source}: ${header.errorMessage}")
                    .setBody(simple(
                        "{\"source\":\"${header.source}\",\"stage\":\"SYNTAX\",\"error\":\"${header.errorMessage}\"}"
                    ))
                    .to("kafka:{{app.topic.invalid}}?brokers={{app.kafka.bootstrap}}")
            .end();

        // EXCEPTION HANDLER FOR SEMANTIC VALIDATION ERRORS
        //
        // This handler catches business-rule validation failures.
        //
        // Examples:
        // - eventId is empty
        // - merchantId missing for PAYMENT_AUTH
        // - unsupported eventType
        //
        // Behavior:
        // - Publish details to the invalid topic
        // - For REST, also return HTTP 400
        // - For Kafka, just log and redirect to invalid topic
        //
        onException(SemanticValidationException.class)
            .handled(true)
            .setHeader("validationStage", constant("SEMANTIC"))
            .setHeader("errorMessage", simple("${exception.message}"))
            .choice()
                .when(header("source").isEqualTo("REST"))
                    .log("Semantic validation failed for REST eventId=${header.eventId}: ${header.errorMessage}")
                    .setBody(simple(
                        "{\"eventId\":\"${header.eventId}\",\"source\":\"${header.source}\",\"stage\":\"SEMANTIC\",\"error\":\"${header.errorMessage}\"}"
                    ))
                    .to("kafka:{{app.topic.invalid}}?brokers={{app.kafka.bootstrap}}")
                    .setHeader(Exchange.HTTP_RESPONSE_CODE, constant(400))
                    .setBody(simple("{\"error\":\"${header.errorMessage}\",\"stage\":\"SEMANTIC\"}"))
                .otherwise()
                    .log("Semantic validation failed for Kafka eventId=${header.eventId}: ${header.errorMessage}")
                    .setBody(simple(
                        "{\"eventId\":\"${header.eventId}\",\"source\":\"${header.source}\",\"stage\":\"SEMANTIC\",\"error\":\"${header.errorMessage}\"}"
                    ))
                    .to("kafka:{{app.topic.invalid}}?brokers={{app.kafka.bootstrap}}")
            .end();

        // REST INBOUND ROUTE
        //
        // Receives events through HTTP POST /events.
        //
        // Steps:
        // 1. Mark the source as REST
        // 2. Parse JSON into InboundEvent
        // 3. Send the message to the shared ingestion pipeline
        // 4. If everything is valid, return HTTP 202
        //
        from("platform-http:/events?httpMethodRestrict=POST")
            .routeId("rest-events-in")
            .setHeader("source", constant("REST"))
            .unmarshal(inboundEventJson)
            .to("direct:ingest")
            .setHeader(Exchange.HTTP_RESPONSE_CODE, constant(202))
            .setBody(simple(
                "{\"status\":\"ACCEPTED\",\"exchangeId\":\"${exchangeId}\",\"eventId\":\"${header.eventId}\"}"
            ));

        // KAFKA INBOUND ROUTE
        //
        // Consumes raw JSON messages from the configured Kafka topic.
        //
        // Steps:
        // 1. Mark the source as KAFKA
        // 2. Convert payload to String
        // 3. Parse JSON into InboundEvent
        // 4. Send the message to the shared ingestion pipeline
        //
        from("kafka:{{app.topic.in}}?brokers={{app.kafka.bootstrap}}")
            .routeId("kafka-events-in")
            .setHeader("source", constant("KAFKA"))
            .convertBodyTo(String.class)
            .unmarshal(inboundEventJson)
            .to("direct:ingest");

        // SHARED INGESTION PIPELINE
        //
        // This route centralizes the common logic for all inbound channels.
        // Both REST and Kafka route messages here.
        //
        // Main responsibilities:
        // 1. Normalize InboundEvent -> CanonicalEvent
        // 2. Normalize and validate occurredAt
        // 3. Populate tracing headers (eventId, correlationId)
        // 4. Run semantic validation
        // 5. If valid, forward to the enrichment stage
        //
        from("direct:ingest")
            .routeId("ingest-pipeline")

            // Step 1: Normalize the inbound representation into the
            // canonical event model used internally by the application.
            .process(exchange -> {
                InboundEvent in = exchange.getMessage().getBody(InboundEvent.class);

                CanonicalEvent ce = new CanonicalEvent();
                ce.setEventId(in.eventId);
                ce.setEventType(in.eventType);
                ce.setCustomerId(in.customerId);
                ce.setMerchantId(in.merchantId);
                ce.setPayload(in.payload);

                // Normalize occurredAt:
                // - If missing, assign current time
                // - If present, parse it as ISO-8601
                if (in.occurredAt == null || in.occurredAt.isBlank()) {
                    ce.setOccurredAt(Instant.now());
                } else {
                    try {
                        ce.setOccurredAt(Instant.parse(in.occurredAt));
                    } catch (DateTimeParseException e) {
                        throw new IllegalArgumentException(
                            "occurredAt must be ISO-8601, e.g. 2026-03-05T12:34:56Z"
                        );
                    }
                }

                // Store eventId in a header for easier access later
                // in logs, tracing, and downstream routes.
                exchange.getMessage().setHeader("eventId", ce.getEventId());

                // Correlation ID propagation:
                // - If a correlationId already exists, keep it
                // - Otherwise, use eventId as the fallback correlation key
                Object corr = exchange.getMessage().getHeader("correlationId");
                if (corr == null || corr.toString().isBlank()) {
                    exchange.getMessage().setHeader("correlationId", ce.getEventId());
                }

                // Replace the current body with the normalized canonical event
                exchange.getMessage().setBody(ce);
            })

            // Step 2: Run semantic validation rules.
            // If validation fails, a SemanticValidationException is thrown
            // and will be handled by the dedicated exception handler above.
            .process(exchange -> {
                CanonicalEvent event = exchange.getMessage().getBody(CanonicalEvent.class);
                EventSemanticValidator.validate(event);
            })

            // Step 3: Log a successful validation and normalization step.
            // At this point, the event is considered valid and safe to
            // continue into downstream processing.
            .log("Valid event exchangeId=${exchangeId} correlationId=${header.correlationId} eventId=${header.eventId} body=${body}")

            // Forward valid events to the next stage in the pipeline.
            .to("direct:enrich");

        // ENRICHMENT PLACEHOLDER ROUTE
        //
        // This is just a temporary placeholder for the next phase.
        // Any event reaching this route has already passed:
        // - JSON parsing
        // - normalization
        // - semantic validation
        //
        from("direct:enrich")
            .routeId("enrich-placeholder")
            .log("Event ready for enrichment eventId=${header.eventId}");
    }
}