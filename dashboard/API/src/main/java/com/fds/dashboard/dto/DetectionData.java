package com.fds.dashboard.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.math.BigDecimal;
import java.time.OffsetDateTime;

public record DetectionData(
        @JsonProperty("tx_id")
        @NotBlank String txId,

        @JsonProperty("risk_score")
        @NotNull @DecimalMin("0.0") BigDecimal riskScore,

        @JsonProperty("threshold")
        @NotNull @DecimalMin("0.0") BigDecimal threshold,

        @JsonProperty("is_suspicious")
        @NotNull Boolean isSuspicious,

        @JsonProperty("model_version")
        @NotBlank String modelVersion,

        @JsonProperty("processed_at")
        @NotNull OffsetDateTime processedAt
) {
}
