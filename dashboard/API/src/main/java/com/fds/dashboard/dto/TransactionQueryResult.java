package com.fds.dashboard.dto;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/** Joined transaction and detection data returned by the query API. */
public record TransactionQueryResult(
        @JsonProperty("schema_version") String schemaVersion,
        @JsonProperty("tx_id") String txId,
        Integer step,
        @JsonProperty("nameOrig") String nameOrig,
        @JsonProperty("nameDest") String nameDest,
        String type,
        BigDecimal amount,
        @JsonProperty("oldbalanceOrg") BigDecimal oldbalanceOrg,
        @JsonProperty("risk_score") BigDecimal riskScore,
        BigDecimal threshold,
        @JsonProperty("is_suspicious") Boolean isSuspicious,
        @JsonProperty("model_version") String modelVersion,
        @JsonProperty("processed_at") LocalDateTime processedAt
) {
}
