package com.fds.dashboard.repository;

import com.fds.dashboard.dto.TransactionData;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.math.BigDecimal;
import java.util.Optional;

@Repository
public class TransactionRepository {

    private final JdbcTemplate jdbcTemplate;

    public TransactionRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public boolean existsByTxId(String txId) {
        Boolean exists = jdbcTemplate.queryForObject(
                "SELECT EXISTS (SELECT 1 FROM TransactionData WHERE tx_id = ?)",
                Boolean.class,
                txId
        );
        return Boolean.TRUE.equals(exists);
    }

    public Optional<TransactionData> findByTxId(String txId) {
        return jdbcTemplate.query(
                "SELECT schema_version, tx_id, step, nameOrig, nameDest, type, amount, oldbalanceOrg " +
                        "FROM TransactionData WHERE tx_id = ?",
                (rs, rowNum) -> new TransactionData(
                        rs.getString("schema_version"),
                        rs.getString("tx_id"),
                        rs.getInt("step"),
                        rs.getString("nameOrig"),
                        rs.getString("nameDest"),
                        rs.getString("type"),
                        BigDecimal.valueOf(rs.getDouble("amount")),
                        BigDecimal.valueOf(rs.getDouble("oldbalanceOrg"))
                ),
                txId
        ).stream().findFirst();
    }

    public void insert(TransactionData data) {
        jdbcTemplate.update(
                "INSERT INTO TransactionData " +
                        "(schema_version, tx_id, step, nameOrig, nameDest, type, amount, oldbalanceOrg) " +
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                data.schemaVersion(),
                data.txId(),
                data.step(),
                data.nameOrig(),
                data.nameDest(),
                data.type(),
                data.amount(),
                data.oldbalanceOrg()
        );
    }
}
