from pyspark.sql import *
from pyspark.sql.functions import *
from pyspark.sql.types import *
from argparse import Namespace
from prophecy.test import BaseTestCase
from prophecy.test.utils import *
from hsbcsparkunittestdemov1pipeline1.graph.card_payment_filter import *
from hsbcsparkunittestdemov1pipeline1.config.ConfigStore import *


class card_payment_filterTest(BaseTestCase):

    def test_unit_test_(self):
        dfIn0 = createDfFromResourceFiles(
            self.spark,
            'test/resources/data/hsbcsparkunittestdemov1pipeline1/graph/card_payment_filter/in0/schema.json',
            'test/resources/data/hsbcsparkunittestdemov1pipeline1/graph/card_payment_filter/in0/data/test_unit_test_.json',
            'in0'
        )
        dfOut = createDfFromResourceFiles(
            self.spark,
            'test/resources/data/hsbcsparkunittestdemov1pipeline1/graph/card_payment_filter/out/schema.json',
            'test/resources/data/hsbcsparkunittestdemov1pipeline1/graph/card_payment_filter/out/data/test_unit_test_.json',
            'out'
        )
        dfOutComputed = card_payment_filter(self.spark, dfIn0)
        assertDFEquals(dfOut.select("txn_type"), dfOutComputed.select("txn_type"), self.maxUnequalRowsToShow)

    def test_unit_test__1(self):
        dfIn0 = createDfFromResourceFiles(
            self.spark,
            'test/resources/data/hsbcsparkunittestdemov1pipeline1/graph/card_payment_filter/in0/schema.json',
            'test/resources/data/hsbcsparkunittestdemov1pipeline1/graph/card_payment_filter/in0/data/test_unit_test__1.json',
            'in0'
        )
        dfOutComputed = card_payment_filter(self.spark, dfIn0)
        assertPredicates(
            "out",
            dfOutComputed,
            list(
              zip(
                [(col("transaction_id") != col("account_id")),
                 (col("transaction_id").isNotNull() & (substring(col("transaction_id"), 1, 1) == lit("T")))],
                ["transaction_id_1", "transaction_id_2"]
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
