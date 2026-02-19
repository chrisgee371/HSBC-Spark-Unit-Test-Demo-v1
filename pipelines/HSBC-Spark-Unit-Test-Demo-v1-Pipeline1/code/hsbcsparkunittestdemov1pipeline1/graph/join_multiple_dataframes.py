from pyspark.sql import *
from pyspark.sql.functions import *
from pyspark.sql.types import *
from prophecy.utils import *
from prophecy.libs import typed_lit
from hsbcsparkunittestdemov1pipeline1.config.ConfigStore import *
from hsbcsparkunittestdemov1pipeline1.functions import *

def join_multiple_dataframes(
        spark: SparkSession,
        in0: DataFrame,
        in1: DataFrame,
        in2: DataFrame, 
        in3: DataFrame
) -> DataFrame:
    return in0\
        .alias("in0")\
        .join(in1.alias("in1"), (col("in0.account_id") == col("in1.account_id")), "inner")\
        .join(in2.alias("in2"), (col("in1.customer_id") == col("in2.customer_id")), "inner")\
        .join(in3.alias("in3"), (col("in1.customer_id") == col("in3.customer_id")), "inner")\
        .select(col("in0.transaction_id").alias("transaction_id"), col("in0.account_id").alias("account_id"), col("in0.transaction_ts").alias("transaction_ts"), col("in0.posting_date").alias("posting_date"), col("in0.txn_type").alias("txn_type"), col("in0.amount").alias("amount"), col("in0.currency").alias("currency"), col("in0.merchant_name").alias("merchant_name"), col("in0.merchant_category").alias("merchant_category"), col("in0.channel").alias("channel"), col("in1.customer_id").alias("customer_id"), col("in1.account_type").alias("account_type"), col("in1.open_date").alias("open_date"), col("in1.status").alias("status"), col("in1.balance").alias("balance"), col("in1.branch_code").alias("branch_code"), col("in1.last_activity_at").alias("last_activity_at"), col("in2.first_name").alias("first_name"), col("in2.last_name").alias("last_name"), col("in2.date_of_birth").alias("date_of_birth"), col("in2.email").alias("email"), col("in2.phone").alias("phone"), col("in2.country").alias("country"), col("in2.kyc_status").alias("kyc_status"), col("in2.risk_rating").alias("risk_rating"), col("in2.created_at").alias("created_at"), col("in2.updated_at").alias("updated_at"))
