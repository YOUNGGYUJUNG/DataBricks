from databricks.connect import DatabricksSession

spark = (
    DatabricksSession.builder
    .profile("STUDY")
    .serverless(True)
    .getOrCreate()
)

spark.sql("""
    DESCRIBE HISTORY workspace.silver.members_scd2
""").select(
    "version",
    "timestamp",
    "operation"
).show(30, truncate=False)

spark.sql("""
    SELECT *
    FROM workspace.silver.members_scd2 VERSION AS OF 8
""").show()

spark.sql("""
    SELECT *
    FROM workspace.silver.members_scd2 VERSION AS OF 9
""").show()

spark.sql("""
    SELECT *
    FROM workspace.silver.members_scd2 VERSION AS OF 11
""").show()

spark.sql("""
    RESTORE TABLE workspace.silver.members_scd2 
    TO VERSION AS OF 8
""").show()

spark.sql("""
    DESCRIBE HISTORY workspace.silver.members_scd2
""").select(
    "version", "timestamp", "operation"
).show(5, truncate=False)

spark.sql("""
    RESTORE TABLE workspace.silver.members_scd2
    TO VERSION AS OF 11
""").show()

spark.table("workspace.silver.members_scd2").show()

spark.sql("""
    VACUUM workspace.silver.members_scd2
    RETAIN 168 HOURS
    DRY RUN
""").show(truncate=False)