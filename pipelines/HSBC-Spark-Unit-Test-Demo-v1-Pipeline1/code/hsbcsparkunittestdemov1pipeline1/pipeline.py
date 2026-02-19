from pyspark.sql import *
from pyspark.sql.functions import *
from pyspark.sql.types import *
from hsbcsparkunittestdemov1pipeline1.config.ConfigStore import *
from hsbcsparkunittestdemov1pipeline1.functions import *
from prophecy.utils import *
from hsbcsparkunittestdemov1pipeline1.graph import *

def pipeline(spark: SparkSession) -> None:
    df_demos_transactions = demos_transactions(spark)
    df_card_payment_filter = card_payment_filter(spark, df_demos_transactions)
    df_demos_accounts = demos_accounts(spark)
    df_open_status_filter = open_status_filter(spark, df_demos_accounts)
    df_demos_customers = demos_customers(spark)
    df_verified_kyc_only = verified_kyc_only(spark, df_demos_customers)
    df_noop_with_catalog_query_out0, df_noop_with_catalog_query_out1 = noop_with_catalog_query(
        spark, 
        df_demos_customers
    )
    df_join_multiple_dataframes = join_multiple_dataframes(
        spark, 
        df_card_payment_filter, 
        df_open_status_filter, 
        df_verified_kyc_only, 
        df_noop_with_catalog_query_out0
    )
    df_add_txn_type_column = add_txn_type_column(spark, df_join_multiple_dataframes)
    fin_data_out(spark, df_add_txn_type_column)
    df_universal_qc_report = universal_qc_report(spark, df_demos_customers)
    df_load_iter27_left_table = load_iter27_left_table(spark)
    df_Directory_1 = Directory_1(spark)

def main():
    spark = SparkSession.builder\
                .enableHiveSupport()\
                .appName("HSBC-Spark-Unit-Test-Demo-v1-Pipeline1")\
                .getOrCreate()
    Utils.initializeFromArgs(spark, parse_args())
    spark.conf.set("prophecy.metadata.pipeline.uri", "pipelines/HSBC-Spark-Unit-Test-Demo-v1-Pipeline1")
    spark.conf.set("spark.default.parallelism", "4")
    spark.conf.set("spark.sql.legacy.allowUntypedScalaUDF", "true")
    registerUDFs(spark)
    
    MetricsCollector.instrument(
        spark = spark,
        pipelineId = "pipelines/HSBC-Spark-Unit-Test-Demo-v1-Pipeline1",
        config = Config
    )(
        pipeline
    )

if __name__ == "__main__":
    main()
