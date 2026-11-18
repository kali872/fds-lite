package com.fds.dashboard.repository;

import com.fds.dashboard.dto.DetectionData;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.time.LocalDateTime;
import java.time.ZoneOffset;

@Repository
public class DetectionRepository {

    private final JdbcTemplate jdbcTemplate;

    public DetectionRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public boolean existsByTxId(String txId) {
        Boolean exists = jdbcTemplate.queryForObject(
                "SELECT EXISTS (SELECT 1 FROM DetectionData WHERE tx_id = ?)",
                Boolean.class,
                txId
        );
        return Boolean.TRUE.equals(exists);
    }

    public void insert(DetectionData data) {
        jdbcTemplate.update(
                "INSERT INTO DetectionData " +
                        "(tx_id, risk_score, threshold, is_suspicious, model_version, processed_at) " +
                        "VALUES (?, ?, ?, ?, ?, ?)",
                data.txId(),
                data.riskScore(),
                data.threshold(),
                data.isSuspicious(),
                data.modelVersion(),
                LocalDateTime.ofInstant(data.processedAt().toInstant(), ZoneOffset.UTC)
        );
    }
}
