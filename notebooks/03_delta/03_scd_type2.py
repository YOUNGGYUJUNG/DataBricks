from databricks.connect import DatabricksSession
from pyspark.sql import functions as F

spark = (
    DatabricksSession.builder
    .profile("STUDY")
    .serverless(True)
    .getOrCreate()
)

spark.sql("""
    CREATE OR REPLACE TABLE workspace.silver.members_scd2 (
        member_id INT,
        member_name STRING,
        city STRING,
        start_date DATE,
        end_date DATE,
        is_current BOOLEAN
    )
    USING DELTA
""")

spark.sql("""
    INSERT INTO workspace.silver.members_scd2
    VALUES
        (1, '김민수', '서울', DATE '2026-01-01', NULL, true),
        (2, '이영희', '부산', DATE '2026-01-01', NULL, true),
        (3, '박지호', '대전', DATE '2026-01-01', NULL, true)
""")

spark.table("workspace.silver.members_scd2").show()

source_df = spark.createDataFrame(
    [
        (1, "김민수", "부산", "2026-06-01"),
        (4, "최서연", "서울", "2026-06-01")
    ],
    ["member_id", "member_name", "city", "effective_date"]
).withColumn(
    "effective_date",
    F.to_date("effective_date")
)

source_df.createOrReplaceTempView("members_update")

spark.sql("""
    MERGE INTO workspace.silver.members_scd2 AS t
    USING members_update AS s

    ON t.member_id = s.member_id
        AND t.is_current = true

    WHEN MATCHED AND (
        NOT (t.city <=> s.city)
        OR NOT (t.member_name <=> s.member_name)
    )
    THEN UPDATE SET
        t.end_date = s.effective_date,
        t.is_current = false
""")

spark.sql("""
    INSERT INTO workspace.silver.members_scd2
    SELECT
        s.member_id,
        s.member_name,
        s.city,
        s.effective_date,
        CAST(NULL AS DATE),
        true
    FROM members_update AS s
    LEFT ANTI JOIN workspace.silver.members_scd2 AS t
        ON s.member_id = t.member_id
        AND t.is_current = true
""")

spark.table(
    "workspace.silver.members_scd2"
).orderBy(
    "member_id", "start_date"
).show()

spark.sql("""
    SELECT *
    FROM workspace.silver.members_scd2
    WHERE start_date <= '2026-03-01' AND (end_date > '2026-03-01' OR end_date IS NULL)
""").show()

spark.sql("""
    SELECT *
    FROM workspace.silver.members_scd2
    WHERE start_date <= '2026-06-01' AND (end_date > '2026-06-01' OR end_date IS NULL)
""").show()

spark.sql("""
    SELECT *
    FROM workspace.silver.members_scd2
    WHERE start_date <= '2026-07-01' AND (end_date > '2026-07-01' OR end_date IS NULL)
""").show()