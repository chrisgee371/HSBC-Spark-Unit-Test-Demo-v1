from pyspark.sql import *
from pyspark.sql.functions import *
from pyspark.sql.types import *
from prophecy.utils import *
from prophecy.libs import typed_lit
from hsbcsparkunittestdemov1pipeline1.config.ConfigStore import *
from hsbcsparkunittestdemov1pipeline1.functions import *

def add_txn_type_column(spark: SparkSession, in0: DataFrame) -> DataFrame:
    return in0.select(
        col("transaction_id"), 
        col("account_id"), 
        col("transaction_ts"), 
        col("posting_date"), 
        lower(col("txn_type")).alias("txn_type"), 
        col("amount"), 
        col("merchant_name"), 
        col("merchant_category"), 
        col("channel"), 
        col("account_type"), 
        col("currency"), 
        col("open_date"), 
        col("status"), 
        col("balance"), 
        col("branch_code"), 
        col("last_activity_at"), 
        col("customer_id"), 
        col("first_name"), 
        col("last_name"), 
        col("date_of_birth"), 
        col("email"), 
        col("phone"), 
        col("country"), 
        col("kyc_status"), 
        col("risk_rating"), 
        col("created_at"), 
        col("updated_at")
    )
