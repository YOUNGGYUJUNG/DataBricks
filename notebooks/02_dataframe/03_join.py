from databricks.connect import DatabricksSession
from pyspark.sql import functions as F

spark = (
    DatabricksSession.builder
    .serverless()
    .profile("STUDY")
    .getOrCreate()
)

orders_df = spark.table("workspace.bronze.orders")
members_df = spark.table("workspace.bronze.members")

members_df.show()
members_df.printSchema()

# Inner Join을 사용하여 주문자 정보를 조회
orders_df.join(
    members_df,
    on="member_id",
    how="inner"
).show()

# Left Anti Join을 사용해서 주문 이력이 없는 회원을 찾기
members_df.join(
    orders_df,
    on="member_id",
    how="left_anti"
).show()

# Left Join, groupBy(), F.sum(), fillna()를 활용하여 모든 회원의 총 구매액 계산
members_df.join(
    orders_df,
    on="member_id",
    how="left"
).fillna(0, subset=["total_amount"]).groupBy("member_id").agg(
    F.sum(F.col("total_amount")).alias("order_total_amount")
).show()

# Broadcast Join 실행 계획 확인
joined_df = orders_df.join(
    F.broadcast(members_df),
    on="member_id",
    how="inner"
)

joined_df.explain()

print("=== Broadcast Join ===")

orders_df.join(
    F.broadcast(members_df),
    on="member_id"
).explain()

print("=== Merge Join Hint ===")

orders_df.hint("merge").join(
    members_df,
    on="member_id"
).explain()
