package com.joxette.api.error;

import org.springframework.http.HttpStatus;

import java.util.List;
import java.util.Map;

public class ValidationException extends JoxetteException {

    /** Per-field failures rendered as the {@code errors} extension: {@code [{field, message}]}; empty for none. */
    private final List<Map<String, String>> errors;

    public ValidationException(String detail) {
        this(detail, List.of());
    }

    private ValidationException(String detail, List<Map<String, String>> errors) {
        super(HttpStatus.BAD_REQUEST, ErrorTypes.VALIDATION, "Validation Failed", detail, ErrorCodes.VALIDATION);
        this.errors = errors;
    }

    public static ValidationException field(String field, String reason) {
        return new ValidationException("Invalid value for '" + field + "': " + reason,
                List.of(Map.of("field", field, "message", reason)));
    }

    /**
     * {@code original} reported for an indexed {@code field} ({@code fields[2].expression},
     * {@code entities.fixture[1].idExpression}): the detail and the message stay {@code original}'s.
     */
    public static ValidationException at(String field, ValidationException original) {
        String message = original.errors().isEmpty() ? original.detail() : original.errors().getFirst().get("message");
        return new ValidationException(original.detail(), List.of(Map.of("field", field, "message", message)));
    }

    public List<Map<String, String>> errors() {
        return errors;
    }
}
