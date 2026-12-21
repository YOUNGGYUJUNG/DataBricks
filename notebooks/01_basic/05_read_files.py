from databricks.connect import DatabricksSession

spark = DatabricksSession.builder.serverless().profile("STUDY").getOrCreate()

members_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("/Volumes/workspace/bronze/raw_files/members.csv")
)
members_df.show();
members_df.printSchema();
print(members_df.count());
order_df = (
    spark.read.json("/Volumes/workspace/bronze/raw_files/orders.json")
)
payment_df = (
    spark.read.json("/Volumes/workspace/bronze/raw_files/payments.json")
)
order_df.show(truncate=False)
order_df.printSchema()
print(order_df.count())
payment_df.show(truncate=False)
payment_df.printSchema()
print(payment_df.count())