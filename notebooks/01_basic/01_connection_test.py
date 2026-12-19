from databricks.connect import DatabricksSession
from pyspark.sql import functions as F

# 1. Databricks 원격 Spark 세션 생성
spark = (
    DatabricksSession.builder
    .serverless()
    .profile("STUDY")
    .getOrCreate()
)

# 2. 현재 연결 정보 확인
spark.sql("""
    SELECT
        current_user() AS user_name,
        current_catalog() AS catalog_name,
        current_schema() AS schema_name
""").show(truncate=False)

# 3. 테스트 데이터 생성
df = spark.range(1, 11)

# 4. 새로운 컬럼 생성
result = df.withColumn(
    "amount",
    F.col("id") * 1000
)

# 5. 결과 출력
result.show()

print("Databricks Connection Success")