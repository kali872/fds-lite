package com.fds.dashboard.dto;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.OffsetDateTime;

/** Alert 컨테이너에 전달할 최소한의 이상 거래 정보. */
public record SuspiciousAlertRequest(
        @JsonProperty("is_suspicious") Boolean isSuspicious,
        @JsonProperty("processed_at") OffsetDateTime processedAt,
        @JsonProperty("tx_id") String txId,
        @JsonProperty("nameOrig") String nameOrig,
        @JsonProperty("type") String type
) {
}
