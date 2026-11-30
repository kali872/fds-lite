package com.fds.dashboard.repository;

import com.fds.dashboard.dto.DetectionData;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Optional;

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

    public Optional<DetectionData> findByTxId(String txId) {
        return jdbcTemplate.query(
                "SELECT tx_id, risk_score, threshold, is_suspicious, model_version, processed_at " +
                        "FROM DetectionData WHERE tx_id = ?",
                (rs, rowNum) -> new DetectionData(
                        rs.getString("tx_id"),
                        BigDecimal.valueOf(rs.getDouble("risk_score")),
                        BigDecimal.valueOf(rs.getDouble("threshold")),
                        rs.getBoolean("is_suspicious"),
                        rs.getString("model_version"),
                        rs.getObject("processed_at", LocalDateTime.class).atOffset(ZoneOffset.UTC)
                ),
                txId
        ).stream().findFirst();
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
