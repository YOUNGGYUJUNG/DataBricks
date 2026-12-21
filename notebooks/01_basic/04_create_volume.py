from databricks.connect import DatabricksSession

spark = DatabricksSession.builder.serverless().profile("STUDY").getOrCreate()
queries = [
    """
    CREATE VOLUME IF NOT EXISTS workspace.bronze.raw_files
    """,
    """
        SHOW VOLUMES IN workspace.bronze
        """,

]
for query in queries:
    print(query)
    spark.sql(query).show(100, truncate=False)
