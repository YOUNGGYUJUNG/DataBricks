from databricks.connect import DatabricksSession
from pyspark.sql import functions as F

spark = (
    DatabricksSession.builder
    .serverless()
    .profile("STUDY")
    .getOrCreate()
)

# Bronze 테이블 목록 확인
spark.sql("SHOW TABLES IN workspace.bronze").show()

# 주문 테이블 Dataframe으로 불러오기
orders_df = spark.table("workspace.bronze.orders")

# 데이터 조회
orders_df.show(truncate=False)

# 데이터 구조 확인
orders_df.printSchema()

#전체 데이터 건수 확인
print(orders_df.count())

# order_id, member_id, total_amount 컬럼만 조회하기
orders_df.select("order_id", "member_id", "total_amount").show()

# 주문 총금액이 10,000원 이상인 주문만 조회하기
orders_df.filter(F.col("total_amount") >= 10000).show()

# 주문 총금액의 10%를 할인 금액으로 계산하여 discount_amount 컬럼을 추가하기
orders_df.withColumn(
    "discount_amount",
    F.col("total_amount") / 100 * 90
).show()

# 1. 주문 총금액이 10,000원 이상
# 2. 10% 할인 금액을 discount_amount로 추가
# 3. 할인 후 결제 금액을 final_amount로 추가
# 4. 필요한 컬럼만 출력
(
    orders_df
        .filter(F.col("total_amount")>=10000)
        .withColumn(
            "discount_amount", F.col("total_amount") * 0.1
        ).withColumn(
            "final_amount", F.col("total_amount") * 0.9
        ).select("order_id", "total_amount", "discount_amount", "final_amount")
        .show()  
)

# 1. order_date를 Date 타입으로 변환
# 2. total_amount를 DECIMAL(12,2) 타입으로 변환
# 3. year, month, day 컬럼 추가
# 4. 변환된 데이터와 Schema 출력

result_df = (
    orders_df
        .withColumn(
            "order_date", F.to_date("order_date", "yyyy-MM-dd")
        )
        .withColumn(
            "total_amount", F.col("total_amount").cast("decimal(12,2)")
        )
        .withColumn(
            "year", F.year("order_date")
        )
        .withColumn(
            "month", F.month("order_date")
        )
        .withColumn(
            "day", F.day("order_date")
        ).select("order_id", "order_date", "total_amount", "year", "month", "day")
)

result_df.printSchema()
result_df.show()

null_df = spark.createDataFrame(
    [
        (1001, 14500),
        (1002, None),
        (1003, 9000),
        (1004, None),
        (1005, 13300)
    ],
    ["order_id", "total_amount"]
)

# total_amount가 NULL이 아닌 데이터만 조회
(
    null_df
        .dropna(subset=["total_amount"])
        .show()
)

# fillna()를 이용해 NULL 금액을 0으로 변경하고 출력
null_df.fillna(0, subset=["total_amount"]).show()

# F.coalesce()를 이용해 NULL 금액을 0으로 변경한 새로운 컬럼 clean_amount를 추가
(
    null_df.withColumn(
        "clean_amount", F.coalesce(F.col("total_amount"), F.lit(0))
    ).show()
)

# orders_df의 items 배열을 분리해서 다음 4개 컬럼을 조회하세요.
# - order_id
# - member_id
# - product_id
# - quantity
items_df = (
    orders_df.select(
        "order_id", F.explode("items").alias("item")
    )
)
items_df.select("order_id", F.col("item.product_id"), F.col("item.quantity")).show()
print(items_df.count())