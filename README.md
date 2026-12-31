# Databricks Data Engineer Professional 실습

**2026-12-31 · 1~3일차 학습 완료 · 4일차 진행 중 (약 13%) · 4일차 확인 문제 2/2**

**현재 4일차 Structured Streaming (Study Kit M01) 진행 중:** Batch/Streaming, Micro-batch, Trigger(`processingTime`, `availableNow`, `once`, 기본값), 쿼리 종료 방식 및 증분 처리 개념을 학습했고 확인 문제 2/2 정답. 다음은 Checkpoint와 Output Mode, 이후 Watermark, 상태 관리, foreachBatch, UDF, Lakeflow SDP/AUTO CDC, 의존성 관리 및 테스트이다. 3일차 실습과 이론 평가(8/8)는 완료했다. 시험 예정일은 2027-01-09이다.

## 학습 기준 (2026-12-28 확정)

**일정 변경 (2026-12-31):** 기존 회차 및 날짜는 지연이 없다는 계획 기준으로 유지한다. 1/5까지 신규 학습, 1/6 모의평가, 1/7 취약 영역 및 최종 점검, 1/8은 보유 연습문제 자료 2회분 풀이와 오답 정리 전용일로 확보한다. 실제 진도는 별도로 기록하며 미완료 항목을 완료 처리하지 않는다.

사용자가 합격 사례에 활용되었다고 확인한 [Databricks_DE_Professional_2026_Study_Kit](study-kit/README.md)을 주교재로 사용한다. 원본 Markdown 자료 18개는 저장소의 `study-kit/`에 함께 보관한다. M00~M06, S01~S06, A01~A03의 실제 목차와 32개 최종 점검 항목을 기준으로 학습 및 평가 범위를 관리한다. 공식 문서는 교재의 최신 기능 및 기술적 오류를 확인할 때 보조 자료로 사용한다.

- 수업 전 해당 모듈의 이론과 실전 예제를 읽고, 함수별 문법·실행 예제·예상 결과를 먼저 설명한다.
- 이미 확인한 기초 실습은 반복하지 않고 교재에서 아직 학습하지 않은 심화 항목을 우선한다.
- 평가는 A02의 함정 유형과 A03의 시나리오 문제 수준을 참고해 새 문제를 구성한다. 단순 문법 확인 점수와 Professional 시험 대비 점수를 구분한다.
- 3일차에 M03의 VARIANT, Quarantine, SCD, Metric Views 등 계획 항목을 학습했다. 실행 검증 여부는 날짜별 학습 기록에서 구분한다.

[날짜별 학습 기록](docs/study-log.md) · [연결 테스트](notebooks/01_basic/01_connection_test.py) · [거래 데이터 검증](notebooks/01_basic/02_catalog_schema.py)

| 상태 | 학습 내용 |
|---|---|
| 완료 | Serverless 원격 Spark 연결, Unity Catalog 탐색, 테이블 구조 조회 |
| 완료 | 판매 거래 5건 계산 검증, 전체 거래 중 비교 가능한 금액 불일치 0건 확인 |
| 복습 | 과제 6에서 NULL 검사와 금액 불일치 조건을 결합해 재실행 |
| 완료 | [스키마 3개 생성](notebooks/01_basic/03_create_schema.py) 및 [관리형 볼륨 생성](notebooks/01_basic/04_create_volume.py) |
| 완료 | 원본 파일 4개 업로드 및 내용 검증, [회원 CSV와 주문·결제 JSON 읽기](notebooks/01_basic/05_read_files.py) |
| 완료 | [회원 Delta 테이블 생성 및 SQL 조회](notebooks/01_basic/06_create_delta_table.py) · 관리형 Delta, 원본 5건 일치 |
| 완료 | 주문 Delta 테이블 `workspace.bronze.orders` 조회 성공, 원본 8건 확인 |
| 완료 | [DataFrame 기본·NULL·배열 정제](notebooks/02_dataframe/01_dataframe_basic.py) |
| 완료 | [상품별 집계](notebooks/02_dataframe/02_aggregation.py) · 12개 주문 상품 행, 5개 상품 |
| 완료 | [Join 및 Broadcast Join](notebooks/02_dataframe/03_join.py) · `PhotonBroadcastHashJoin` 초기 계획 확인 |
| 완료 | [Window 및 중복 제거](notebooks/02_dataframe/04_window.py) · 최신 주문, LAG, 회원별 합계·비중 |
| 완료 | [Silver Delta 테이블 생성 및 검증](notebooks/02_dataframe/05_silver_table.py) · 8건, 원금 90,400원, 할인 9,040원, 결제 81,360원 |
| 완료 | [Window Frame](notebooks/02_dataframe/04_window.py) · 회원별 내림차순 누적 금액 검증, ROWS/RANGE 이론 |
| 완료 | [MERGE 및 멱등성](notebooks/03_delta/01_merge.py) · 3회 반복 4건/44,800원, 중복 정제 후 5건/59,900원 |
| 완료 | [SCD Type 1](notebooks/03_delta/02_scd_type1.py) · 4건, 최신 정보 반영 |
| 완료 | [SCD Type 2](notebooks/03_delta/03_scd_type2.py) · 5건, 현재 4건, 시점별 조회 |
| 완료 | [Time Travel / RESTORE / VACUUM DRY RUN](notebooks/03_delta/04_time_travel.py) · 과거 버전 조회 및 복원 |
| 완료 | [CDF](notebooks/03_delta/05_change_data_feed.py) · 변경 5행, 최신 변경 2행 |
| 완료 | [VARIANT](notebooks/03_delta/06_variant.py) · JSON 구조 차이 및 누락 필드 조회 |

3일차 스크립트는 실습용 테이블을 초기화하거나 변경한다. Time Travel/RESTORE 및 CDF의 버전 번호는 현재 학습 환경에 맞춰져 있으므로 다른 워크스페이스에서는 `DESCRIBE HISTORY`로 확인 후 조정한다. Join 힌트 비교 코드의 실행 결과는 아직 확인하지 않았다.

다른 PC에서 같은 워크스페이스를 사용한다면 기존 `workspace.bronze.members`, `workspace.bronze.orders`, `workspace.silver.orders_clean` 테이블을 활용한다. 원본 데이터 파일은 저장소에 포함하지 않는다. Silver 테이블 생성 코드를 재실행하기 전 저장 모드를 확인한다.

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

다른 PC에서는 저장소의 `README.md`, `docs/study-log.md`, `study-kit/README.md`를 순서대로 읽고 다음 학습을 진행한다. Study Kit를 별도로 다운로드할 필요가 없다.
