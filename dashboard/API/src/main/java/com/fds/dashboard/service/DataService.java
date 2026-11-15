package com.fds.dashboard.service;

import com.fds.dashboard.dto.DashboardRequest;
import com.fds.dashboard.dto.DataReceipt;
import com.fds.dashboard.repository.DetectionRepository;
import com.fds.dashboard.repository.TransactionRepository;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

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
}
