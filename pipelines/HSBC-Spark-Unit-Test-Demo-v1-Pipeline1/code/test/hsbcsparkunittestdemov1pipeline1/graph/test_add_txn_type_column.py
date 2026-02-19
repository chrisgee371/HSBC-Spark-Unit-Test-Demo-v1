from pyspark.sql import *
from pyspark.sql.functions import *
from pyspark.sql.types import *
from argparse import Namespace
from prophecy.test import BaseTestCase
from prophecy.test.utils import *
from hsbcsparkunittestdemov1pipeline1.graph.add_txn_type_column import *
from hsbcsparkunittestdemov1pipeline1.config.ConfigStore import *


class add_txn_type_columnTest(BaseTestCase):

    def test_unit_test_(self):
        dfIn0 = createDfFromResourceFiles(
            self.spark,
            'test/resources/data/hsbcsparkunittestdemov1pipeline1/graph/add_txn_type_column/in0/schema.json',
            'test/resources/data/hsbcsparkunittestdemov1pipeline1/graph/add_txn_type_column/in0/data/test_unit_test_.json',
            'in0'
        )
        dfOutComputed = add_txn_type_column(self.spark, dfIn0)
        assertPredicates(
            "out",
            dfOutComputed,
            list(zip([(col("txn_type") == lower(col("txn_type")))], ["txn_type_lower"]))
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
