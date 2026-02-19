from pyspark.sql import *
from pyspark.sql.functions import *
from pyspark.sql.types import *
from prophecy.utils import *
from prophecy.libs import typed_lit
from hsbcsparkunittestdemov1pipeline1.config.ConfigStore import *
from hsbcsparkunittestdemov1pipeline1.functions import *

def verified_kyc_only(spark: SparkSession, in0: DataFrame) -> DataFrame:
    return in0.filter((col("kyc_status") == lit("VERIFIED")))
