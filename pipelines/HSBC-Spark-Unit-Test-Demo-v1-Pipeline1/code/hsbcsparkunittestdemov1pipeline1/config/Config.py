from prophecy.config import ConfigBase


class Config(ConfigBase):

    def __init__(self, test_var: str=None, **kwargs):
        self.spark = None
        self.update(test_var)

    def update(self, test_var: str="temp_val", **kwargs):
        prophecy_spark = self.spark
        self.test_var = test_var
        pass
