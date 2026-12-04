$ErrorActionPreference = "Stop"

Write-Host "GroundTruthData 정답 데이터를 입력합니다."
Write-Host "이미 존재하는 tx_id는 INSERT IGNORE로 건너뜁니다."

docker compose exec -T mysql sh -c 'MYSQL_PWD="$MYSQL_PASSWORD" mysql --protocol=TCP -h 127.0.0.1 -u "$MYSQL_USER" "$MYSQL_DATABASE" < /opt/fds/mysql-init/03-create-ground-truth-data.sql'
if ($LASTEXITCODE -ne 0) {
    throw "정답 데이터 입력에 실패했습니다. MySQL 로그와 오류 내용을 확인하세요."
}

Write-Host "GroundTruthData 입력이 완료되었습니다." -ForegroundColor Green
