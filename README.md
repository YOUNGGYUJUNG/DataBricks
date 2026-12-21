# Databricks Data Engineer Professional 실습

**2026-12-21 · 1일차 약 95% 진행 · 이론 평가 5/5 (100점)**

**다음 실습은 주문 Delta 테이블 생성**이다. 주문 JSON을 읽어 `workspace.bronze.orders`로 저장하고 테이블 상세 정보와 PySpark 조회 결과 8건을 확인한다. 예상 잔여 시간은 10~15분이다. 진행률은 1일차 예상 소요 시간 기준이다.

[날짜별 학습 기록](docs/study-log.md) · [연결 테스트](notebooks/01_basic/01_connection_test.py) · [거래 데이터 검증](notebooks/01_basic/02_catalog_schema.py)

| 상태 | 학습 내용 |
|---|---|
| 완료 | Serverless 원격 Spark 연결, Unity Catalog 탐색, 테이블 구조 조회 |
| 완료 | 판매 거래 5건 계산 검증, 전체 거래 중 비교 가능한 금액 불일치 0건 확인 |
| 복습 | 과제 6에서 NULL 검사와 금액 불일치 조건을 결합해 재실행 |
| 완료 | [스키마 3개 생성](notebooks/01_basic/03_create_schema.py) 및 [관리형 볼륨 생성](notebooks/01_basic/04_create_volume.py) |
| 완료 | 원본 파일 4개 업로드 및 내용 검증, [회원 CSV와 주문·결제 JSON 읽기](notebooks/01_basic/05_read_files.py) |
| 완료 | [회원 Delta 테이블 생성 및 SQL 조회](notebooks/01_basic/06_create_delta_table.py) · 관리형 Delta, 원본 5건 일치 |
| 다음 | 주문 Delta 테이블 생성 및 검증 후 2일차 DataFrame 수업 |

다른 PC에서 같은 워크스페이스를 사용한다면 기존 볼륨 `/Volumes/workspace/bronze/raw_files/`에서 `orders.json`을 읽어 이어간다. 원본 데이터 파일은 저장소에 포함하지 않는다. 회원 테이블은 다시 만들 필요가 없다.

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
