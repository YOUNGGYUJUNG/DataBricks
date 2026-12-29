from databricks.connect import DatabricksSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = (
    DatabricksSession.builder
    .serverless()
    .profile("STUDY")
    .getOrCreate()
)

orders_df = spark.table("workspace.bronze.orders")

# 회원별 가장 최근 주문 조회
# - member_id 기준으로 그룹 지정
# - order_date 내림차순 정렬
# - row_number()를 이용해 순번 부여
# - 순번이 1인 데이터만 필터링

window_spec = (
    Window
    .partitionBy("member_id")
    .orderBy(F.col("order_date").desc())
)
date_window = (
    Window
    .partitionBy("member_id")
    .orderBy(F.col("order_date").asc())
)

(
    orders_df
    .withColumn(
        "No",
        F.row_number().over(window_spec)
    )
    .filter(F.col("No") == 1)
    .select("member_id", "order_id", "order_date")
    .orderBy("member_id")
    .show()
)
# 회원별 이전 주문 금액 조회
# lag()를 이용해 previous_amount 컬럼을 추가

(
    orders_df.withColumn(
        "previous_amount",
        F.lag("total_amount", 1).over(date_window)
    ).show()
)

# 회원별 총 구매액 및 구매 비중
# Window 합계를 이용해 member_total_sales를 추가하고, 자신의 주문 금액이 회원 전체 구매 금액에서 차지하는 비중을 계산
window2_spec = (
    Window
    .partitionBy("member_id")
)
(
    orders_df
        .fillna(0, subset=["total_amount"])
        .withColumn(
            "member_total_sales",
            F.sum(F.col("total_amount")).over(window2_spec)
        )
        .withColumn(
            "rate",
            F.round(
                F.col("total_amount") / F.col("member_total_sales") *100, 2
            )
        ).show()
)

duplicate_df = spark.createDataFrame(
    [
        (1001, 14500, "2026-06-01"),
        (1001, 15000, "2026-06-02"),
        (1002, 8400, "2026-06-01"),
        (1002, 9000, "2026-06-03"),
        (1003, 12000, "2026-06-01"),
        (1003, 12000, "2026-06-01")
    ],
    ["order_id", "total_amount", "updated_at"]
)

duplicate_df.show()

# duplicate_df에서 updated_at을 기준으로 최신 주문 데이터만 남기기
dup_window = (
    Window
    .partitionBy("order_id")
    .orderBy(F.col("updated_at").desc())
)

(
    duplicate_df
        .withColumn(
            "No",
            F.row_number().over(dup_window)
        ).filter(F.col("No") == 1)
        .drop("No")
        .show()
)

# 회원별 누적 주문 금액
# - member_id 기준 그룹 지정
# - order_date 오름차순 정렬
# - 첫 번째 행부터 현재 행까지 합산
# - running_total 컬럼 생성
stack_window=(
    Window
    .partitionBy("member_id")
    .orderBy(F.col("order_date").desc())
    .rowsBetween(Window.unboundedPreceding, Window.currentRow)
)
(
    orders_df
        .withColumn(
            "running_total",
            F.sum("total_amount").over(stack_window)
        ).show()
)