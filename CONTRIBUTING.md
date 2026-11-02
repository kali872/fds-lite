# FDS-Lite 협업 규칙

## 브랜치 구조

`feature/* → develop → main`

- `main`: 발표·배포 가능한 기준 브랜치. 기본 브랜치로 유지합니다.
- `develop`: 기능을 통합하고 테스트하는 브랜치입니다.
- `feature/*`: 작업 단위로 만들고 PR이 병합된 뒤 삭제합니다.

현재 실제 생성된 상시 브랜치는 main과 develop입니다. 아직 시작하지 않은 기능의 빈 브랜치는 미리 만들지 않습니다.

## 작업 시작

```bash
git fetch origin
git switch develop
git pull --ff-only origin develop
git switch -c feature/12-add-amount-rule
```

브랜치 이름은 예시입니다. 작업에 맞게 `feature/<이슈번호>-<작업명>`, `fix/<이슈번호>-<수정명>`, `docs/<작업명>`을 사용합니다.

## Pull Request

1. 작업 브랜치를 push합니다.
2. 기능 PR의 base를 반드시 `develop`으로 선택합니다. 저장소 기본 브랜치가 main이므로 PR 생성 시 확인합니다.
3. 변경 목적, 관련 Issue, 검증 결과를 작성합니다.
4. 다른 팀원 최소 1명이 리뷰한 뒤 병합합니다. 미해결 리뷰 의견을 먼저 처리합니다.
5. feature/fix/docs PR은 원칙적으로 Squash merge합니다. 병합 후 해당 작업 브랜치만 삭제합니다.
6. 발표·배포할 시점에 `develop → main` PR을 만들고 통합 검증 후 Merge commit 방식으로 병합합니다.

main과 develop은 직접 push, force push, 삭제하지 않는 것을 팀 규칙으로 합니다. 현재 초기 협업 설정 커밋은 팀 개발 전 부트스트랩입니다.

## 현재 GitHub 제한

비공개 저장소의 현재 계정에서는 브랜치 보호 기능이 제공되지 않습니다. 따라서 리뷰 1명 필수, 직접 push 금지 등은 현재 서버에서 강제되는 설정이 아니라 팀 운영 규칙입니다.

CI 워크플로와 필수 status check는 아직 설정하지 않았습니다. CI를 추가하고 보호 기능을 사용할 수 있게 되면 main/develop에 PR 필수, 리뷰 1명, 대화 해결, 실제 CI check 통과, force push·삭제 금지를 설정합니다. 존재하지 않는 CI check를 미리 필수로 등록하지 않습니다.

## 병합 전 확인

- PR 대상이 develop인지 확인합니다. 릴리스 PR만 main을 대상으로 합니다.
- 실행한 테스트와 결과, 미실행 이유를 기록합니다.
- 비밀번호, 토큰, .env, 실제 자격 증명은 커밋하지 않습니다.
- 대용량 원본 데이터와 DB 데이터는 Git에 넣지 않습니다.
- main과 develop은 병합 후에도 삭제하지 않습니다.
- 이번 설정에서는 작업 브랜치 자동 삭제를 켜지 않습니다. 보호되지 않은 develop을 릴리스 후 자동 삭제하는 실수를 피하기 위해 작업 브랜치만 수동 삭제합니다.
