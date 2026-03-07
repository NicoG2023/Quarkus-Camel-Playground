package com.acme.validation;

public class SemanticValidationException extends RuntimeException {
    public SemanticValidationException(String message) {
        super(message);
    }
}