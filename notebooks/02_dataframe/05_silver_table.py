from databricks.connect import DatabricksSession
from pyspark.sql import functions as F

spark = (
    DatabricksSession.builder
    .serverless()
    .profile("STUDY")
    .getOrCreate()
)

orders_df = spark.table("workspace.bronze.orders")

# clean_df = (
#     orders_df.withColumn(
#         "order_date",
#         F.to_date("order_date", "yyyy-MM-dd")
#     )
#     .withColumn(
#         "total_amount",
#         F.col("total_amount").cast("decimal(12,2)")
#     ).filter(
#         (F.col("order_id").isNotNull()) &
#         (F.col("member_id").isNotNull()) &
#         (F.col("total_amount").isNotNull()) &
#         (F.col("total_amount") > 0)
#     ).withColumn(
#         "discount_amount",
#         F.col("total_amount") * 0.1
#     ).withColumn(
#         "Sale_amount",
#         F.col("total_amount") * 0.9
#     ).withColumn(
#         "processed_at",
#         F.current_timestamp()
#     ).distinct()
# )
# (
#     clean_df.write
#     .format("delta")
#     .mode("error")
#     .saveAsTable("workspace.silver.orders_clean")
# )

silver_df = spark.table("workspace.silver.orders_clean")

silver_df.printSchema()
silver_df.show()

silver_df.agg(
    F.count("*").alias("row_count"),
    F.sum("total_amount").alias("total_sales"),
    F.sum("discount_amount").alias("total_discount"),
    F.sum("Sale_amount").alias("final_sales")
).show()