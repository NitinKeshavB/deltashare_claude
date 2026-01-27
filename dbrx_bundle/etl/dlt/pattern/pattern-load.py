import dlt
from pyspark.sql import functions as F


def get_conf(key: str, default: str = None) -> str:
    v = spark.conf.get(key, default)
    if v is None or str(v).strip() == "":
        raise ValueError(f"Missing required pipeline config: {key}")
    return v


SOURCE_TABLE = get_conf("pipelines.source_table")
TARGET_DATASET = get_conf("pipelines.target_table")  # e.g. customers_history
KEYS = [k.strip() for k in get_conf("pipelines.keys").split(",")]
SCD_TYPE = int(get_conf("pipelines.scd_type"))

if SCD_TYPE not in (1, 2):
    raise ValueError("SCD_TYPE has to be either 1 or 2 ")

SEQUENCE_COL = get_conf("pipelines.sequence_by", "_commit_version")
DELETE_EXPR = get_conf("pipelines.delete_expr", "_change_type = 'delete'")

SOURCE_VIEW = SOURCE_TABLE.replace(".", "_")


@dlt.view(name=f"{SOURCE_VIEW}")
def src_cdf():
    return spark.readStream.format("delta").option("readChangeFeed", "true").table(SOURCE_TABLE)


dlt.create_streaming_table(TARGET_DATASET)
dlt.apply_changes(
    target=TARGET_DATASET,
    source=SOURCE_VIEW,
    keys=KEYS,
    sequence_by=F.col(SEQUENCE_COL),
    apply_as_deletes=F.expr(DELETE_EXPR),
    stored_as_scd_type=SCD_TYPE,
    except_column_list=["_change_type", "_commit_version", "_commit_timestamp"],
)
