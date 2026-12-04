package com.fds.dashboard.dto;

import com.fasterxml.jackson.annotation.JsonProperty;

public record DataReceipt(
        String status,
        @JsonProperty("tx_id") String txId,
        String message
) {
}
