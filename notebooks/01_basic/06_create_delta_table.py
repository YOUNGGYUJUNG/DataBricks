from databricks.connect import DatabricksSession

spark = DatabricksSession.builder.serverless().profile("STUDY").getOrCreate()

members_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("/Volumes/workspace/bronze/raw_files/members.csv")
)
(members_df.write
    .format("delta")
    .mode("ignore")
    .saveAsTable("workspace.bronze.members")
)
spark.sql("SELECT * FROM workspace.bronze.members").show()
