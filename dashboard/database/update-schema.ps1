$ErrorActionPreference = "Stop"

Write-Host "기존 MySQL 데이터베이스를 schema_version/step/nameOrig/nameDest 형식으로 변경합니다."
Write-Host "실행 전에 mysql_data 볼륨을 백업했는지 확인하세요." -ForegroundColor Yellow
Write-Host "기존 행에서 복구할 수 없는 step/nameOrig/nameDest 값은 NULL로 유지됩니다." -ForegroundColor Yellow

# API를 중지한 상태에서 프로젝트 루트에서 실행하세요.
docker compose exec -T mysql sh -c 'MYSQL_PWD="$MYSQL_PASSWORD" mysql --protocol=TCP -h 127.0.0.1 -u "$MYSQL_USER" "$MYSQL_DATABASE" < /opt/fds/mysql-migrations/002-restore-step-and-account-fields.sql'
if ($LASTEXITCODE -ne 0) {
    throw "DB 마이그레이션에 실패했습니다. MySQL 로그와 오류 내용을 확인하세요."
}

Write-Host "DB 마이그레이션이 완료되었습니다." -ForegroundColor Green
