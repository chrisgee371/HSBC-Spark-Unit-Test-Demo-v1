import unittest

from test.hsbcsparkunittestdemov1pipeline1.graph.test_join_multiple_dataframes import *
from test.hsbcsparkunittestdemov1pipeline1.graph.test_add_txn_type_column import *
from test.hsbcsparkunittestdemov1pipeline1.graph.test_card_payment_filter import *

if __name__ == "__main__":
    runner = unittest.TextTestRunner()
    runner.run(unittest.TestSuite())
