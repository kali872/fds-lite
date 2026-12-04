package com.fds.dashboard.service;

import com.fds.dashboard.dto.DashboardRequest;
import com.fds.dashboard.dto.DataReceipt;
import com.fds.dashboard.repository.DetectionRepository;
import com.fds.dashboard.repository.TransactionRepository;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import com.fds.dashboard.dto.DetectionData;
import com.fds.dashboard.dto.TransactionData;

import java.time.temporal.ChronoUnit;
import java.util.Objects;

@Service
public class DataService {

    private final DetectionRepository detectionRepository;
    private final TransactionRepository transactionRepository;

    public DataService(
            DetectionRepository detectionRepository,
            TransactionRepository transactionRepository
    ) {
        this.detectionRepository = detectionRepository;
        this.transactionRepository = transactionRepository;
    }

    /**
     * Persists the detection and transaction records as one database transaction.
     * The database primary keys provide the final duplicate guard if concurrent
     * requests pass the preliminary existence checks at the same time.
     */
    @Transactional
    public DataReceipt accept(DashboardRequest request) {
        String detectionTxId = request.detection().txId();
        String transactionTxId = request.transaction().txId();

        if (!Objects.equals(detectionTxId, transactionTxId)) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "detection.tx_id and transaction.tx_id must match"
            );
        }

        boolean detectionExists = detectionRepository.existsByTxId(detectionTxId);
        boolean transactionExists = transactionRepository.existsByTxId(detectionTxId);

        if (detectionExists && transactionExists && sameAsStored(request)) {
            // Idempotent retry: the worker re-sends the identical cached result after a
            // crash between the API commit and the Kafka offset commit. Nothing is
            // written again, and the caller may safely treat this as stored.
            return new DataReceipt(
                    "ALREADY_STORED",
                    detectionTxId,
                    "Identical detection and transaction records were already stored."
            );
        }

        if (detectionExists || transactionExists) {
            throw new ResponseStatusException(
                    HttpStatus.CONFLICT,
                    "tx_id has already been received: " + detectionTxId
            );
        }

        // Both inserts commit together; if either insert fails, Spring rolls back both.
        detectionRepository.insert(request.detection());
        transactionRepository.insert(request.transaction());

        return new DataReceipt(
                "STORED",
                detectionTxId,
                "Detection and transaction records were stored successfully."
        );
    }

    /**
     * True only when both stored rows equal the request. Numbers are compared as the
     * DOUBLE values the insert wrote, and processed_at at the DATETIME(3) precision.
     */
    private boolean sameAsStored(DashboardRequest request) {
        DetectionData d = request.detection();
        TransactionData t = request.transaction();
        return detectionRepository.findByTxId(d.txId())
                .map(stored -> sameDouble(stored.riskScore(), d.riskScore())
                        && sameDouble(stored.threshold(), d.threshold())
                        && Objects.equals(stored.isSuspicious(), d.isSuspicious())
                        && Objects.equals(stored.modelVersion(), d.modelVersion())
                        && Math.abs(ChronoUnit.MICROS.between(
                                stored.processedAt().toInstant(), d.processedAt().toInstant())) <= 500)
                .orElse(false)
                && transactionRepository.findByTxId(t.txId())
                .map(stored -> Objects.equals(stored.schemaVersion(), t.schemaVersion())
                        && Objects.equals(stored.step(), t.step())
                        && Objects.equals(stored.nameOrig(), t.nameOrig())
                        && Objects.equals(stored.nameDest(), t.nameDest())
                        && Objects.equals(stored.type(), t.type())
                        && sameDouble(stored.amount(), t.amount())
                        && sameDouble(stored.oldbalanceOrg(), t.oldbalanceOrg()))
                .orElse(false);
    }

    private static boolean sameDouble(java.math.BigDecimal a, java.math.BigDecimal b) {
        return Double.compare(a.doubleValue(), b.doubleValue()) == 0;
    }
}
