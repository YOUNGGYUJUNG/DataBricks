from databricks.connect import DatabricksSession

spark = (
    DatabricksSession.builder
    .profile("STUDY")
    .serverless(True)
    .getOrCreate()
)

spark.sql("""
    CREATE OR REPLACE TABLE workspace.bronze.orders_variant (
        id INT,
        payload VARIANT
    )
    USING DELTA
""")

spark.sql("""
    INSERT INTO workspace.bronze.orders_variant
    SELECT
        1,
        parse_json('{"order_id":1001,"amount":14500}')
    UNION ALL
    SELECT
        2,
        parse_json('{"order_id":1002,"discount":1000,"city":"서울"}')
""")

spark.sql("""
    SELECT
        id,
        payload:order_id::INT AS order_id,
        payload:amount::INT AS amount,
        payload:discount::INT AS discount,
        payload:city::STRING AS city
    FROM workspace.bronze.orders_variant
""").show()