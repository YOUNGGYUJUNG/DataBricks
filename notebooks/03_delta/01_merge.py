from databricks.connect import DatabricksSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = DatabricksSession.builder.profile("STUDY").serverless(True).getOrCreate()

target_df = spark.createDataFrame(
    [
        (1001, 14500),
        (1002, 8400),
        (1003, 9000)
    ],
    ["order_id", "total_amount"]
)

target_df.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.silver.orders_merge_practice")

spark.table(
    "workspace.silver.orders_merge_practice"
).show()

source_df = spark.createDataFrame(
    [
        (1001, 15000),
        (1004, 12400)
    ],
    ["order_id", "total_amount"]
)

source_df.createOrReplaceTempView("orders_update")

source_df.show()

spark.sql("""
    MERGE INTO workspace.silver.orders_merge_practice AS t
    USING orders_update AS s
    ON t.order_id = s.order_id

    WHEN MATCHED THEN
        UPDATE SET t.total_amount = s.total_amount

    WHEN NOT MATCHED THEN
        INSERT (order_id, total_amount)
        VALUES (s.order_id, s.total_amount)
""").show()

# 주문 테이블 Dataframe으로 불러오기
updated_df = spark.table("workspace.silver.orders_merge_practice")
print(updated_df.count())
(
    updated_df
    .groupBy("order_id")
    .agg(
        F.sum("total_amount").alias("Sum")
    ).show()
)

merge_sql = """
    MERGE INTO workspace.silver.orders_merge_practice AS t
    USING orders_update AS s
    ON t.order_id = s.order_id

    WHEN MATCHED THEN
        UPDATE SET t.total_amount = s.total_amount

    WHEN NOT MATCHED THEN
        INSERT (order_id, total_amount)
        VALUES (s.order_id, s.total_amount)
"""

for i in range(3):
    spark.sql(merge_sql)

    print(f"MERGE 실행 {i + 1}회")

    spark.table(
        "workspace.silver.orders_merge_practice"
    ).agg(
        F.count("*").alias("row_count"),
        F.sum("total_amount").alias("total_sales")
    ).show()

duplicate_source_df = spark.createDataFrame(
    [
        (1001, 16000, "2026-06-10"),
        (1001, 17000, "2026-06-11"),
        (1002, 9500, "2026-06-11"),
        (1005, 12000, "2026-06-11")
    ],
    ["order_id", "total_amount", "updated_at"]
)

duplicate_source_df.createOrReplaceTempView(
    "orders_update"
)

duplicate_source_df.show()

w = Window.partitionBy("order_id").orderBy(
    F.col("updated_at").desc()
)

clean_source_df = (
    duplicate_source_df.withColumn(
        "rn", F.row_number().over(w)
    )
    .filter(F.col("rn") == 1)
    .drop("rn")
)

clean_source_df.createOrReplaceTempView("clean_source_df")

merge_sql2 = """
    MERGE INTO workspace.silver.orders_merge_practice AS t
    USING clean_source_df AS s
    ON t.order_id = s.order_id

    WHEN MATCHED THEN
        UPDATE SET t.total_amount = s.total_amount

    WHEN NOT MATCHED THEN
        INSERT (order_id, total_amount)
        VALUES (s.order_id, s.total_amount)
"""

spark.sql(merge_sql2)

updated_df.show()