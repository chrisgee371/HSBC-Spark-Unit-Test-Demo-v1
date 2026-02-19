from pyspark.sql import *
from pyspark.sql.functions import *
from pyspark.sql.types import *
from prophecy.utils import *
from prophecy.libs import typed_lit
from hsbcsparkunittestdemov1pipeline1.config.ConfigStore import *
from hsbcsparkunittestdemov1pipeline1.functions import *

def noop_with_catalog_query(spark: SparkSession, in0: DataFrame) -> (DataFrame, DataFrame):
    from collections import Counter
    from pyspark.sql import DataFrame

    # -----------------------------
    # out0: straight pass-through
    # -----------------------------
    try:
        out0 = in0 # type: ignore[name-defined]
    except NameError as e:
        raise NameError("Expected an input DataFrame named 'in0' to be wired into this Script gem.") from e

    # ------------------------------------------------------------------
    # Universal quality check (works on ANY DataFrame)
    # Returns results instead of raising, so we can emit a QC output.
    # ------------------------------------------------------------------
    def qc_universal(df: DataFrame, name: str="df", require_non_empty: bool=True) -> dict:
        failures = []

        if df is None:
            return {"name" : name, "result" : "FAIL", "message" : "DataFrame is None"}

        # schema / columns
        cols = df.columns

        if not cols:
            failures.append("0 columns (empty schema)")

        # duplicate column names (common after joins/selects)
        dupes = [c for c, n in Counter(cols).items() if n > 1]

        if dupes:
            failures.append(f"duplicate column names: {dupes}")

        # non-empty check (cheap: only checks existence of at least 1 row)
        if require_non_empty:

            try:
                is_empty = len(df.take(1)) == 0
            except Exception as e:
                is_empty = True
                failures.append(f"could not evaluate emptiness: {e}")

            if is_empty:
                failures.append("0 rows")

        if failures:
            return {"name" : name, "result" : "FAIL", "message" : "; ".join(failures)}

        return {"name" : name, "result" : "PASS", "message" : "OK"}

    # -----------------------------
    # out1: QC-only output
    # -----------------------------
    qc_in0 = qc_universal(in0, "in0", require_non_empty = True) # type: ignore[name-defined]
    qc_out0 = qc_universal(out0, "out0", require_non_empty = True)
    qc_all_result = "PASS" if (qc_out0["result"] == "PASS" and qc_in0["result"] == "PASS") else "FAIL"
    out1 = spark.createDataFrame(
        [{
           "qc_in0_result": qc_in0["result"],
           "qc_in0_message": qc_in0["message"],
           "qc_out0_result": qc_out0["result"],
           "qc_out0_message": qc_out0["message"],
           "qc_all_result": qc_all_result,
         }]
    )

    # NOTE: Ensure the Script gem is configured with TWO outputs: out0 and out1
    return out0, out1

    return (out0, out1)
