package com.fds.dashboard.controller;

import com.fds.dashboard.dto.DashboardRequest;
import com.fds.dashboard.dto.DataReceipt;
import com.fds.dashboard.service.AlertClient;
import com.fds.dashboard.service.DataService;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/data")
public class DataController {

    private final DataService dataService;
    private final AlertClient alertClient;

    public DataController(DataService dataService, AlertClient alertClient) {
        this.dataService = dataService;
        this.alertClient = alertClient;
    }

    @PostMapping
    public ResponseEntity<DataReceipt> receive(@Valid @RequestBody DashboardRequest request) {
        // DataService의 @Transactional 메서드가 반환되면 DB 커밋도 완료된 상태다.
        DataReceipt receipt = dataService.accept(request);

        // 이상 거래인 경우에만 별도 Alert 컨테이너로 전달한다.
        // 알림 전송 실패가 이미 완료된 DB 저장을 취소하거나 API 응답을 실패시키지는 않는다.
        alertClient.notifyIfSuspicious(request);

        return ResponseEntity.ok(receipt);
    }
}
