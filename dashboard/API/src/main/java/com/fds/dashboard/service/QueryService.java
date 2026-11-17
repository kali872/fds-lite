package com.fds.dashboard.service;

import com.fds.dashboard.dto.TransactionQueryResult;
import com.fds.dashboard.repository.QueryRepository;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
public class QueryService {

    private final QueryRepository queryRepository;

    public QueryService(QueryRepository queryRepository) {
        this.queryRepository = queryRepository;
    }

    public List<TransactionQueryResult> findByStep(int step) {
        return queryRepository.findByStep(step);
    }

    public List<TransactionQueryResult> findByType(String type) {
        return queryRepository.findByType(type.trim());
    }

    public List<TransactionQueryResult> findSuspicious() {
        return queryRepository.findSuspicious();
    }
}
