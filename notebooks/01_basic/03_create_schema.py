from databricks.connect import DatabricksSession

spark = DatabricksSession.builder.serverless().profile("STUDY").getOrCreate()
queries = [
    """
    CREATE SCHEMA IF NOT EXISTS workspace.bronze
    """,
    """
        CREATE SCHEMA IF NOT EXISTS workspace.silver
        """,
    """
        CREATE SCHEMA IF NOT EXISTS workspace.gold
        """,
    """
    SHOW SCHEMAS IN workspace;
    """,
]
for query in queries:
    print(query)
    spark.sql(query).show(100, truncate=False)
