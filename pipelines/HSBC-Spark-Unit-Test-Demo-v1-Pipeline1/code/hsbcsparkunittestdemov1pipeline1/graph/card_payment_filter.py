from pyspark.sql import *
from pyspark.sql.functions import *
from pyspark.sql.types import *
from prophecy.utils import *
from prophecy.libs import typed_lit
from hsbcsparkunittestdemov1pipeline1.config.ConfigStore import *
from hsbcsparkunittestdemov1pipeline1.functions import *

def card_payment_filter(spark: SparkSession, in0: DataFrame) -> DataFrame:
    return in0.filter(((col("txn_type") == lit("CARD_PAYMENT")) | (col("txn_type") == lit("FEE"))))
