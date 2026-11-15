package com.fds.dashboard.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.PositiveOrZero;

import java.math.BigDecimal;

public record TransactionData(
        @JsonProperty("tx_id")
        @NotBlank String txId,

        @JsonProperty("step")
        @NotNull @PositiveOrZero Integer step,

        @JsonProperty("nameOrig")
        @NotBlank String nameOrig,

        @JsonProperty("type")
        @NotBlank String type,

        @JsonProperty("amount")
        @NotNull @DecimalMin("0.0") BigDecimal amount,

        @JsonProperty("oldbalanceOrg")
        @NotNull @DecimalMin("0.0") BigDecimal oldbalanceOrg,

        @JsonProperty("amount_ratio")
        @NotNull @DecimalMin("0.0") BigDecimal amountRatio,

        @JsonProperty("orig_tx_count")
        @NotNull @PositiveOrZero Integer origTxCount,

        @JsonProperty("orig_avg_amount")
        @NotNull @DecimalMin("0.0") BigDecimal origAvgAmount
) {
}
