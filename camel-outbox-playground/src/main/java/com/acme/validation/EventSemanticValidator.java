package com.acme.validation;

import com.acme.model.CanonicalEvent;

public final class EventSemanticValidator {

    // Private constructor to prevent instantiation.
    // This class is intended to be used only through its static methods.
    private EventSemanticValidator() {
    }

    public static void validate(CanonicalEvent event) {

        // Defensive check: make sure the event object itself exists.
        // If it is null, there is nothing we can validate.
        if (event == null) {
            throw new SemanticValidationException("Event body is null");
        }

        // Basic required field validation:
        // eventId must always be present because it is the main identifier
        // used later for idempotency, tracing, and logging.
        if (isBlank(event.getEventId())) {
            throw new SemanticValidationException("eventId must not be empty");
        }

        // eventType is mandatory because the business rules depend on it.
        // Without it, we do not know how to interpret the event.
        if (isBlank(event.getEventType())) {
            throw new SemanticValidationException("eventType must not be empty");
        }

        // occurredAt must already be normalized before reaching this validator.
        // If it is null at this point, the event is considered invalid.
        if (event.getOccurredAt() == null) {
            throw new SemanticValidationException("occurredAt must be present or parseable");
        }

        // Apply semantic validation rules depending on the event type.
        // Different event types require different fields.
        switch (event.getEventType()) {

            // Payment-related events require both customerId and merchantId
            // because they represent a relationship between a customer
            // and a merchant in a transaction context.
            case "PAYMENT_AUTH":
            case "PAYMENT_CAPTURE":
                if (isBlank(event.getCustomerId())) {
                    throw new SemanticValidationException(
                        "customerId is required for " + event.getEventType()
                    );
                }
                if (isBlank(event.getMerchantId())) {
                    throw new SemanticValidationException(
                        "merchantId is required for " + event.getEventType()
                    );
                }
                break;

            // Customer creation events require a customerId,
            // but do not necessarily require a merchantId.
            case "CUSTOMER_CREATED":
                if (isBlank(event.getCustomerId())) {
                    throw new SemanticValidationException(
                        "customerId is required for CUSTOMER_CREATED"
                    );
                }
                break;

            // Merchant update events require a merchantId,
            // but do not necessarily require a customerId.
            case "MERCHANT_UPDATED":
                if (isBlank(event.getMerchantId())) {
                    throw new SemanticValidationException(
                        "merchantId is required for MERCHANT_UPDATED"
                    );
                }
                break;

            // Any unknown event type is rejected.
            // This prevents unsupported or unexpected event structures
            // from silently entering the pipeline.
            default:
                throw new SemanticValidationException(
                    "Unsupported eventType: " + event.getEventType()
                );
        }
    }

    // Utility method to centralize null/blank checks.
    // A value is considered blank if it is null or contains only whitespace.
    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}