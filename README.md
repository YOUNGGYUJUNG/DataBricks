# Databricks Data Engineer Professional 실습

**1일차 약 45% 진행 · 다음 실습은 STEP 4, 과제 7 스키마 생성**

마지막 실습은 2026-12-16, 기록 정리는 2026-12-19에 했다. 진행률은 환경 구축을 포함한 1일차 예상 소요 시간 기준이다.

[날짜별 학습 기록](docs/study-log.md) · [연결 테스트](notebooks/01_basic/01_connection_test.py) · [거래 데이터 검증](notebooks/01_basic/02_catalog_schema.py)

| 상태 | 학습 내용 |
|---|---|
| 완료 | Serverless 원격 Spark 연결, Unity Catalog 탐색, 테이블 구조 조회 |
| 완료 | 판매 거래 5건 계산 검증, 전체 거래 중 비교 가능한 금액 불일치 0건 확인 |
| 복습 | 과제 6에서 NULL 검사와 금액 불일치 조건을 결합해 재실행 |
| 다음 | workspace에 bronze, silver, gold 스키마를 생성하고 목록 확인 |
| 이후 | Volume 생성 → 합성 CSV·JSON 업로드 → 첫 Delta 테이블 → SQL·PySpark 조회 → 코드 리뷰 및 예상 문제 |

## 다른 Windows PC에서 이어가기

Git, Python 3.12, VS Code, [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install)를 설치한 뒤 PowerShell에서 실행한다. 기존 실습 환경은 Python 3.12.10과 Databricks Connect 17.3.17이었다.

```powershell
git clone https://github.com/YOUNGGYUJUNG/DataBricks.git
Set-Location DataBricks
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
databricks auth login --profile STUDY
.\.venv\Scripts\python.exe .\notebooks\01_basic\01_connection_test.py
```

로그인 안내에 본인의 워크스페이스 URL을 입력하고 브라우저 인증을 마친다. 테스트에서 ID 1~10과 마지막 줄의 `Databricks Connection Success`를 확인한다. 출력에 계정 정보가 포함될 수 있으므로 원본 로그는 공유하지 않는다.

VS Code에서 프로젝트 폴더를 열고 `Python: Select Interpreter`로 프로젝트의 `.venv`를 선택한다. SQLTools는 선택 사항이다. 이미 복제한 PC에서는 프로젝트 폴더에서 `git pull --ff-only`로 최신 기록을 받는다.
