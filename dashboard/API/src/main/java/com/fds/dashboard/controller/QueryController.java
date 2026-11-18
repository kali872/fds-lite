package com.fds.dashboard.controller;

import com.fds.dashboard.dto.TransactionQueryResult;
import com.fds.dashboard.service.QueryService;
import jakarta.validation.constraints.Min;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/query")
@Validated
public class QueryController {

    private final QueryService queryService;

    public QueryController(QueryService queryService) {
        this.queryService = queryService;
    }

    @GetMapping("/step/{step}")
    public List<TransactionQueryResult> findByStep(@PathVariable @Min(0) int step) {
        return queryService.findByStep(step);
    }

    @GetMapping("/type/{type}")
    public List<TransactionQueryResult> findByType(@PathVariable String type) {
        return queryService.findByType(type);
    }

    @GetMapping("/suspicious")
    public List<TransactionQueryResult> findSuspicious() {
        return queryService.findSuspicious();
    }
}
