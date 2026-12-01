package com.apmosys.aks.exception;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

import jakarta.servlet.http.HttpServletRequest;

/**
 * Global exception handler for all AKS Service controllers.
 *
 * <p>Catches unhandled exceptions that bubble up from any {@code @RestController}
 * and converts them into a consistent JSON error response:
 *
 * <pre>
 * {
 *   "timestamp": "2026-09-28T12:34:56.789Z",
 *   "status":    500,
 *   "error":     "Internal Server Error",
 *   "message":   "...",
 *   "path":      "/api/k8s/node/cpu"
 * }
 * </pre>
 *
 * <p>The filter ({@code ApiLoggingFilter}) already logs the HTTP status code;
 * this handler takes care of structured error bodies and exception-level logging
 * so that individual controllers no longer need try/catch boilerplate for
 * generic error cases.
 */
@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    // -------------------------------------------------------------------------
    // 400 – Bad Request
    // -------------------------------------------------------------------------

    /**
     * Handles missing required {@code @RequestParam} parameters.
     */
    @ExceptionHandler(MissingServletRequestParameterException.class)
    public ResponseEntity<Map<String, Object>> handleMissingParam(
            MissingServletRequestParameterException ex,
            HttpServletRequest request) {

        log.warn("[GLOBAL HANDLER] Missing request parameter '{}' on path [{}]",
                ex.getParameterName(), request.getRequestURI());

        return buildResponse(HttpStatus.BAD_REQUEST,
                "Missing required request parameter: " + ex.getParameterName(),
                request);
    }

    /**
     * Handles type-mismatch in {@code @RequestParam} / {@code @PathVariable}
     * (e.g. passing a string where a number is expected).
     */
    @ExceptionHandler(MethodArgumentTypeMismatchException.class)
    public ResponseEntity<Map<String, Object>> handleTypeMismatch(
            MethodArgumentTypeMismatchException ex,
            HttpServletRequest request) {

        String msg = String.format("Parameter '%s' should be of type %s",
                ex.getName(),
                ex.getRequiredType() != null ? ex.getRequiredType().getSimpleName() : "unknown");

        log.warn("[GLOBAL HANDLER] Type mismatch on path [{}] – {}", request.getRequestURI(), msg);

        return buildResponse(HttpStatus.BAD_REQUEST, msg, request);
    }

    /**
     * Catches {@link IllegalArgumentException} thrown explicitly by service
     * layer validation (e.g. invalid time range).
     */
    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, Object>> handleIllegalArgument(
            IllegalArgumentException ex,
            HttpServletRequest request) {

        log.warn("[GLOBAL HANDLER] IllegalArgumentException on path [{}]: {}",
                request.getRequestURI(), ex.getMessage());

        return buildResponse(HttpStatus.BAD_REQUEST, ex.getMessage(), request);
    }

    // -------------------------------------------------------------------------
    // 500 – Internal Server Error
    // -------------------------------------------------------------------------

    /**
     * Catches all {@link java.io.IOException} instances that were not handled
     * locally (e.g. Elasticsearch connectivity issues).
     */
    @ExceptionHandler(java.io.IOException.class)
    public ResponseEntity<Map<String, Object>> handleIOException(
            java.io.IOException ex,
            HttpServletRequest request) {

        log.error("[GLOBAL HANDLER] IOException on path [{}]: {}",
                request.getRequestURI(), ex.getMessage(), ex);

        return buildResponse(HttpStatus.INTERNAL_SERVER_ERROR,
                "An I/O error occurred while processing the request.", request);
    }

    /**
     * Catch-all handler for any unexpected {@link Exception} not matched above.
     */
    @ExceptionHandler(Exception.class)
    public ResponseEntity<Map<String, Object>> handleGenericException(
            Exception ex,
            HttpServletRequest request) {

        log.error("[GLOBAL HANDLER] Unhandled exception on path [{}]: {}",
                request.getRequestURI(), ex.getMessage(), ex);

        return buildResponse(HttpStatus.INTERNAL_SERVER_ERROR,
                "An unexpected error occurred. Please try again later.", request);
    }

    // -------------------------------------------------------------------------
    // Helper
    // -------------------------------------------------------------------------

    private ResponseEntity<Map<String, Object>> buildResponse(
            HttpStatus status, String message, HttpServletRequest request) {

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("timestamp", Instant.now().toString());
        body.put("status",    status.value());
        body.put("error",     status.getReasonPhrase());
        body.put("message",   message);
        body.put("path",      request.getRequestURI());

        return ResponseEntity.status(status).body(body);
    }
}
