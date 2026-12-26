"""Reads what the pipeline put in the staging folder of one source."""
from functools import reduce

from pyspark.sql import functions as F


def read_csv_files(spark, paths):
    """Each file is read with its own header, because a wildcard read would give all files the header of one."""
    frames = [spark.read.option("header", True).option("escape", '"').csv(p)
              .withColumn("_source_file", F.lit("/".join(p.split("/")[-2:]))) for p in paths]
    return reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), frames)


def read_staged(spark, source, folder, paths):
    """Returns None if there was nothing new. Paths are the files that the copy step left in the folder."""
    if not paths:
        return None
    if source["source_type"] == "files":
        return read_csv_files(spark, sorted(paths))
    if source["source_type"] == "http":
        return spark.read.option("multiLine", True).json(folder)
    return spark.read.parquet(folder)
