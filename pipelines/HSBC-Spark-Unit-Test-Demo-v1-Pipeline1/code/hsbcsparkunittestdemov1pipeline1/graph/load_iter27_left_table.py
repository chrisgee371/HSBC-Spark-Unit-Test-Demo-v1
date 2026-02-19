from pyspark.sql import *
from pyspark.sql.functions import *
from pyspark.sql.types import *
from prophecy.utils import *
from prophecy.libs import typed_lit
from hsbcsparkunittestdemov1pipeline1.config.ConfigStore import *
from hsbcsparkunittestdemov1pipeline1.functions import *

def load_iter27_left_table(spark: SparkSession, ) -> (DataFrame):

    try:
        registerUDFs(spark)
    except NameError:
        print("registerUDFs not working")

    df1 = spark.sql("select * from chris_demos.demos.iter27_left;")

    return df1
