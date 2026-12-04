param(
    [string]$BaseUrl = "http://localhost:18080"
)

$ErrorActionPreference = "Stop"
$BaseUrl = $BaseUrl.TrimEnd('/')

function Invoke-Query([string]$Url) {
    try {
        $response = Invoke-RestMethod -Method Get -Uri $Url -TimeoutSec 30
        $rows = @($response)

        if ($rows.Count -eq 0 -or $null -eq $response) {
            Write-Host "`n조회 결과가 없습니다." -ForegroundColor Yellow
            return
        }

        Write-Host ""
        $rows |
            Select-Object schema_version, tx_id, step, nameOrig, nameDest, type, amount, oldbalanceOrg, risk_score, threshold, is_suspicious, model_version, processed_at |
            Format-Table -AutoSize -Wrap |
            Out-Host
        Write-Host ("총 {0}건 조회되었습니다." -f $rows.Count) -ForegroundColor Green
    }
    catch {
        $status = $null
        if ($_.Exception.Response -and $_.Exception.Response.StatusCode) {
            $status = [int]$_.Exception.Response.StatusCode
        }
        if ($status) {
            Write-Host ("API 요청 실패 (HTTP {0}): {1}" -f $status, $_.Exception.Message) -ForegroundColor Red
        }
        else {
            Write-Host "API에 연결할 수 없습니다. 전체 프로그램이 실행 중인지 확인하세요." -ForegroundColor Red
            Write-Host ("주소: {0}" -f $BaseUrl) -ForegroundColor DarkGray
        }
    }
}

while ($true) {
    Write-Host ""
    Write-Host "================================"
    Write-Host "       FDS Dashboard CLI"
    Write-Host "================================"
    Write-Host ""
    Write-Host "1. Step별 거래 조회"
    Write-Host "2. 거래 유형별 조회"
    Write-Host "3. 이상 거래 조회"
    Write-Host "0. 종료"
    Write-Host ""
    $choice = Read-Host "선택"

    switch ($choice) {
        '1' {
            $stepText = (Read-Host "조회할 Step 입력 (예: 1)").Trim()
            $step = 0
            if ([int]::TryParse($stepText, [ref]$step) -and $step -ge 0) {
                Invoke-Query "$BaseUrl/api/query/step/$step"
            }
            else {
                Write-Host "0 이상의 정수를 입력하세요." -ForegroundColor Yellow
            }
        }
        '2' {
            $type = (Read-Host "조회할 거래 유형 입력 (예: TRANSFER)").Trim()
            if ($type.Length -gt 0) {
                $encodedType = [uri]::EscapeDataString($type)
                Invoke-Query "$BaseUrl/api/query/type/$encodedType"
            }
            else {
                Write-Host "거래 유형을 입력하세요." -ForegroundColor Yellow
            }
        }
        '3' {
            Invoke-Query "$BaseUrl/api/query/suspicious"
        }
        '0' {
            Write-Host "FDS Dashboard CLI를 종료합니다."
            return
        }
        default {
            Write-Host "메뉴에서 0~3 중 하나를 선택하세요." -ForegroundColor Yellow
        }
    }
}
