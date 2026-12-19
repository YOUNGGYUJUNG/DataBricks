from databricks.connect import DatabricksSession

spark = DatabricksSession.builder.serverless().profile("STUDY").getOrCreate()
queries = [
    """
    SELECT st.transactionID, st.product, st.quantity, st.unitPrice, st.totalPrice, st.quantity * st.unitPrice AS calculatedPrice
    FROM samples.bakehouse.sales_transactions st
    WHERE st.quantity IS null or st.unitPrice IS null or st.totalPrice IS null
    """,

]
for query in queries:
    print(query)
    spark.sql(query).show(100, truncate=False)
