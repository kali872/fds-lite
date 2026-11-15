package com.fds.dashboard.dto;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;

public record DashboardRequest(
        @NotNull @Valid DetectionData detection,
        @NotNull @Valid TransactionData transaction
) {
}
