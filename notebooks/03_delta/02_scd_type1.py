from databricks.connect import DatabricksSession
from pyspark.sql import functions as F

spark = (
    DatabricksSession.builder
    .profile("STUDY")
    .serverless(True)
    .getOrCreate()
)

target_df = spark.createDataFrame(
    [
        (1, "김민수", "서울"),
        (2, "이영희", "부산"),
        (3, "박지호", "대전")
    ],
    ["member_id", "member_name", "city"]
)

target_df.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.silver.members_scd1")

source_df = spark.createDataFrame(
    [
        (1, "김민수", "부산"),
        (4, "최서연", "서울")
    ],
    ["member_id", "member_name", "city"]
)

source_df.createOrReplaceTempView("members_update")

SCD_sql = (
    """
        MERGE INTO workspace.silver.members_scd1 AS t
        USING members_update AS s
        ON t.member_id = s.member_id

        WHEN MATCHED THEN
            UPDATE SET
                t.member_name = s.member_name,
                t.city = s.city

        WHEN NOT MATCHED THEN
        INSERT *
    """
)

spark.sql(SCD_sql)
SCD_df = spark.sql("SELECT * FROM workspace.silver.members_scd1")
SCD_df.show()