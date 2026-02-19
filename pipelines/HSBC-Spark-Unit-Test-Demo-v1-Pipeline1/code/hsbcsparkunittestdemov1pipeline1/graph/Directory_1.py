from pyspark.sql import *
from pyspark.sql.functions import *
from pyspark.sql.types import *
from prophecy.utils import *
from prophecy.libs import typed_lit
from hsbcsparkunittestdemov1pipeline1.config.ConfigStore import *
from hsbcsparkunittestdemov1pipeline1.functions import *

def Directory_1(spark: SparkSession) -> DataFrame:
    from prophecy.libs.utils import directory_listing

    return directory_listing(spark, "", False, "*.*")
