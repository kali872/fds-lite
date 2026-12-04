package com.fds.dashboard.exception;

import com.fds.dashboard.dto.DataReceipt;
import jakarta.validation.ConstraintViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.server.ResponseStatusException;

@RestControllerAdvice
public class ApiExceptionHandler {

    @ExceptionHandler(ResponseStatusException.class)
    public ResponseEntity<DataReceipt> handleResponseStatus(ResponseStatusException exception) {
        HttpStatus status = HttpStatus.valueOf(exception.getStatusCode().value());
        return ResponseEntity.status(status).body(new DataReceipt(
                status.is4xxClientError() ? "REJECTED" : "ERROR",
                null,
                exception.getReason()
        ));
    }

    @ExceptionHandler(DuplicateKeyException.class)
    public ResponseEntity<DataReceipt> handleDuplicateKey(DuplicateKeyException exception) {
        return ResponseEntity.status(HttpStatus.CONFLICT).body(new DataReceipt(
                "REJECTED", null, "tx_id has already been received"
        ));
    }

    @ExceptionHandler(ConstraintViolationException.class)
    public ResponseEntity<DataReceipt> handleConstraintViolation(ConstraintViolationException exception) {
        return ResponseEntity.badRequest().body(new DataReceipt(
                "REJECTED", null, "Invalid query parameter: " + exception.getMessage()
        ));
    }
}
