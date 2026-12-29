from databricks.connect import DatabricksSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = (
    DatabricksSession.builder
    .profile("STUDY")
    .serverless(True)
    .getOrCreate()
)

spark.sql("""
    CREATE OR REPLACE TABLE workspace.bronze.orders_cdf (
        order_id INT,
        total_amount INT
    )
    USING DELTA
    TBLPROPERTIES (
        'delta.enableChangeDataFeed' = 'true'
    )
""")

spark.sql("""
    INSERT INTO workspace.bronze.orders_cdf
    VALUES (1001, 14500), (1002, 8400)
""")

spark.sql("""
    UPDATE workspace.bronze.orders_cdf
    SET total_amount = 15000
    WHERE order_id = 1001
""")

spark.sql("""
    DELETE FROM workspace.bronze.orders_cdf
    WHERE order_id = 1002
""")

spark.sql("""
    DESCRIBE HISTORY workspace.bronze.orders_cdf
""").select(
    "version", "timestamp", "operation"
).show()

spark.sql("""
    SELECT *
    FROM table_changes(
        'workspace.bronze.orders_cdf', 1, 4
    )
    ORDER BY _commit_version, _change_type
""").show(truncate=False)

cdf_df = (
    spark.read
    .format("delta")
    .option("readChangeFeed", "true")
    .option("startingVersion", 1)
    .option("endingVersion", 4)
    .table("workspace.bronze.orders_cdf")
)

cdf_df.show(truncate=False)

spark.table("workspace.bronze.orders_cdf").show()

changes_df = cdf_df.filter(
    F.col("_change_type").isin(
        "insert",
        "update_postimage",
        "delete"
    )
)

changes_df.show()

w = Window.partitionBy("order_id").orderBy(
    F.col("_commit_version").desc()
)

latest_changes_df = (
    changes_df
    .withColumn("rn", F.row_number().over(w))
    .filter(F.col("rn") == 1)
    .drop("rn")
)

latest_changes_df.show(truncate=False)