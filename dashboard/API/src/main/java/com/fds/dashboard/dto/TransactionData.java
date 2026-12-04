package com.fds.dashboard.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.PositiveOrZero;

import java.math.BigDecimal;

public record TransactionData(
        @JsonProperty("schema_version")
        @NotBlank String schemaVersion,

        @JsonProperty("tx_id")
        @NotBlank String txId,

        @JsonProperty("step")
        @NotNull @PositiveOrZero Integer step,

        @JsonProperty("nameOrig")
        @NotBlank String nameOrig,

        @JsonProperty("nameDest")
        @NotBlank String nameDest,

        @JsonProperty("type")
        @NotBlank String type,

        @JsonProperty("amount")
        @NotNull @PositiveOrZero BigDecimal amount,

        @JsonProperty("oldbalanceOrg")
        @NotNull @PositiveOrZero BigDecimal oldbalanceOrg
) {
}
