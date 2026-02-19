from pyspark.sql import *
from pyspark.sql.functions import *
from pyspark.sql.types import *
from argparse import Namespace
from prophecy.test import BaseTestCase
from prophecy.test.utils import *
from hsbcsparkunittestdemov1pipeline1.graph.join_multiple_dataframes import *
from hsbcsparkunittestdemov1pipeline1.config.ConfigStore import *


class join_multiple_dataframesTest(BaseTestCase):

    def test_unit_test_(self):
        dfIn0 = createDfFromResourceFiles(
            self.spark,
            'test/resources/data/hsbcsparkunittestdemov1pipeline1/graph/join_multiple_dataframes/in0/schema.json',
            'test/resources/data/hsbcsparkunittestdemov1pipeline1/graph/join_multiple_dataframes/in0/data/test_unit_test_.json',
            'in0'
        )
        dfIn1 = createDfFromResourceFiles(
            self.spark,
            'test/resources/data/hsbcsparkunittestdemov1pipeline1/graph/join_multiple_dataframes/in1/schema.json',
            'test/resources/data/hsbcsparkunittestdemov1pipeline1/graph/join_multiple_dataframes/in1/data/test_unit_test_.json',
            'in1'
        )
        dfIn2 = createDfFromResourceFiles(
            self.spark,
            'test/resources/data/hsbcsparkunittestdemov1pipeline1/graph/join_multiple_dataframes/in2/schema.json',
            'test/resources/data/hsbcsparkunittestdemov1pipeline1/graph/join_multiple_dataframes/in2/data/test_unit_test_.json',
            'in2'
        )
        dfIn3 = createDfFromResourceFiles(
            self.spark,
            'test/resources/data/hsbcsparkunittestdemov1pipeline1/graph/join_multiple_dataframes/in3/schema.json',
            'test/resources/data/hsbcsparkunittestdemov1pipeline1/graph/join_multiple_dataframes/in3/data/test_unit_test_.json',
            'in3'
        )
        dfOutComputed = join_multiple_dataframes(self.spark, dfIn0, dfIn1, dfIn2, dfIn3)
        assertPredicates("out", dfOutComputed, list(zip([(col("merchant_category") != lit(""))], ["test1"])))

    def test_unit_test__1(self):
        dfIn0 = createDfFromResourceFiles(
            self.spark,
            'test/resources/data/hsbcsparkunittestdemov1pipeline1/graph/join_multiple_dataframes/in0/schema.json',
            'test/resources/data/hsbcsparkunittestdemov1pipeline1/graph/join_multiple_dataframes/in0/data/test_unit_test__1.json',
            'in0'
        )
        dfIn1 = createDfFromResourceFiles(
            self.spark,
            'test/resources/data/hsbcsparkunittestdemov1pipeline1/graph/join_multiple_dataframes/in1/schema.json',
            'test/resources/data/hsbcsparkunittestdemov1pipeline1/graph/join_multiple_dataframes/in1/data/test_unit_test__1.json',
            'in1'
        )
        dfIn2 = createDfFromResourceFiles(
            self.spark,
            'test/resources/data/hsbcsparkunittestdemov1pipeline1/graph/join_multiple_dataframes/in2/schema.json',
            'test/resources/data/hsbcsparkunittestdemov1pipeline1/graph/join_multiple_dataframes/in2/data/test_unit_test__1.json',
            'in2'
        )
        dfIn3 = createDfFromResourceFiles(
            self.spark,
            'test/resources/data/hsbcsparkunittestdemov1pipeline1/graph/join_multiple_dataframes/in3/schema.json',
            'test/resources/data/hsbcsparkunittestdemov1pipeline1/graph/join_multiple_dataframes/in3/data/test_unit_test__1.json',
            'in3'
        )
        dfOutComputed = join_multiple_dataframes(self.spark, dfIn0, dfIn1, dfIn2, dfIn3)
        assertPredicates(
            "out",
            dfOutComputed,
            list(
              zip(
                [col("transaction_id").isNotNull(), col("account_id").isNotNull(), col("customer_id").isNotNull()],
                ["test1", "test2", "test3"]
              )
            )
        )

    def setUp(self):
        BaseTestCase.setUp(self)
        import os
        fabricName = os.environ['FABRIC_NAME']
        Utils.initializeFromArgs(
            self.spark,
            Namespace(
              file = f"configs/resources/hsbcsparkunittestdemov1pipeline1/{fabricName}.json",
              config = None,
              overrideJson = None,
              defaultConfFile = None
            )
        )
