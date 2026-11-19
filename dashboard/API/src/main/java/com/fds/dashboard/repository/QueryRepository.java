package com.fds.dashboard.repository;

import com.fds.dashboard.dto.TransactionQueryResult;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public class QueryRepository {

    private static final String SELECT_JOINED = """
            SELECT t.schema_version, t.tx_id, t.step, t.nameOrig, t.nameDest,
                   t.type, t.amount, t.oldbalanceOrg,
                   d.risk_score, d.threshold, d.is_suspicious, d.model_version, d.processed_at
            FROM TransactionData t
            INNER JOIN DetectionData d ON d.tx_id = t.tx_id
            """;

    private static final RowMapper<TransactionQueryResult> ROW_MAPPER = (rs, rowNum) ->
            new TransactionQueryResult(
                    rs.getString("schema_version"),
                    rs.getString("tx_id"),
                    (Integer) rs.getObject("step"),
                    rs.getString("nameOrig"),
                    rs.getString("nameDest"),
                    rs.getString("type"),
                    rs.getBigDecimal("amount"),
                    rs.getBigDecimal("oldbalanceOrg"),
                    rs.getBigDecimal("risk_score"),
                    rs.getBigDecimal("threshold"),
                    rs.getBoolean("is_suspicious"),
                    rs.getString("model_version"),
                    rs.getTimestamp("processed_at").toLocalDateTime()
            );

    private final JdbcTemplate jdbcTemplate;

    public QueryRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public List<TransactionQueryResult> findByStep(int step) {
        return jdbcTemplate.query(
                SELECT_JOINED + " WHERE t.step = ? ORDER BY d.processed_at DESC, t.tx_id",
                ROW_MAPPER, step
        );
    }

    public List<TransactionQueryResult> findByType(String type) {
        return jdbcTemplate.query(
                SELECT_JOINED + " WHERE UPPER(t.type) = UPPER(?) ORDER BY d.processed_at DESC, t.tx_id",
                ROW_MAPPER, type
        );
    }

    public List<TransactionQueryResult> findSuspicious() {
        return jdbcTemplate.query(
                SELECT_JOINED + " WHERE (d.is_suspicious = TRUE OR d.risk_score >= d.threshold) " +
                        "ORDER BY d.processed_at DESC, t.tx_id",
                ROW_MAPPER
        );
    }
}
