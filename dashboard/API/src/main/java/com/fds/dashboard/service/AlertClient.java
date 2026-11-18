package com.fds.dashboard.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fds.dashboard.dto.DashboardRequest;
import com.fds.dashboard.dto.SuspiciousAlertRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

@Component
public class AlertClient {

    private static final Logger log = LoggerFactory.getLogger(AlertClient.class);

    private final ObjectMapper objectMapper;
    private final HttpClient httpClient;
    private final String alertUrl;

    public AlertClient(
            ObjectMapper objectMapper,
            @Value("${alert.url:http://alert:8081}") String alertUrl
    ) {
        this.objectMapper = objectMapper;
        this.alertUrl = alertUrl;
        this.httpClient = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(3))
                .build();
    }

    public void notifyIfSuspicious(DashboardRequest request) {
        if (!Boolean.TRUE.equals(request.detection().isSuspicious())) {
            return;
        }

        SuspiciousAlertRequest alert = new SuspiciousAlertRequest(
                true,
                request.detection().processedAt(),
                request.transaction().txId(),
                request.transaction().nameOrig(),
                request.transaction().type()
        );

        try {
            String json = objectMapper.writeValueAsString(alert);
            log.info("Alert request JSON: {}", json);

            HttpRequest httpRequest = HttpRequest.newBuilder()
                    .uri(URI.create(alertUrl + "/internal/alerts/suspicious"))
                    .timeout(Duration.ofSeconds(8))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(json))
                    .build();

            HttpResponse<String> response = httpClient.send(
                    httpRequest,
                    HttpResponse.BodyHandlers.ofString()
            );

            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                log.warn(
                        "Discord alert service returned HTTP status {} for tx_id {}. Response: {}",
                        response.statusCode(),
                        request.detection().txId(),
                        response.body()
                );
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            log.warn("Discord alert request was interrupted for tx_id {}",
                    request.detection().txId(), exception);
        } catch (IOException | IllegalArgumentException exception) {
            // 알림 전송 실패가 이미 저장된 거래의 재전송이나 중복 처리를 유발하지 않도록 한다.
            log.warn("Could not send Discord alert for tx_id {}",
                    request.detection().txId(), exception);
        }
    }
}
