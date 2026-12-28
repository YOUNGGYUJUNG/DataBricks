from databricks.connect import DatabricksSession
from pyspark.sql import functions as F

spark = (
    DatabricksSession.builder
    .serverless()
    .profile("STUDY")
    .getOrCreate()
)

orders_df = spark.table("workspace.bronze.orders")

items_df = (
    orders_df
    .select("order_id", F.explode("items").alias("item"))
    .select("order_id", "item.*")
)

# product_id별 상품 판매 수량 합계를 total_quantity로 계산
items_df.groupBy("product_id").agg(
    F.sum("quantity").alias("total_quantity")
).show()

# 상품이 주문에 등장한 횟수를 order_count로 추가
items_df.groupBy("product_id").agg(
    F.count("product_id").alias("order_count")
).show()

# total_quantity 기준 내림차순으로 정렬
items_df.groupBy("product_id").agg(
    F.sum("quantity").alias("total_quantity")
).orderBy(F.col("total_quantity").desc()).show()

(
    items_df
    .groupBy("product_id")
    .agg(
        F.sum("quantity").alias("total_quantity"),
        F.count("order_id").alias("order_count")
    )
    .orderBy(F.col("total_quantity").desc())
    .show()
)