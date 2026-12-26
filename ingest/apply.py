"""Moves staged rows into the bronze tables. Knows nothing about any single source."""
from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F

META = ("_source_file", "_run_id", "_loaded_at", "_row_hash")


class LoadError(Exception):
    """A source broke one of the rules. The message goes into the log."""


def split(names):
    return [n.strip() for n in names.split(",")]


def compare_columns(incoming, target):
    """Both are {column: type}. Returns the columns that are new, gone, or have another type."""
    new = [c for c in incoming if c not in target]
    gone = [c for c in target if c not in incoming]
    changed = [f"{c} ({target[c]} to {t})" for c, t in incoming.items() if c in target and target[c] != t]
    return new, gone, changed


def columns_of(df):
    return {f.name: f.dataType.simpleString() for f in df.schema.fields if f.name not in META}


def prepare(df, keys, order_by, run_id):
    """Checks the keys, keeps the latest row of each key, and adds the technical columns."""
    missing = [k for k in keys if k not in df.columns]
    if missing:
        raise LoadError(f"key column missing: {', '.join(missing)}")
    empty_key = F.greatest(*[F.col(k).isNull().cast("int") for k in keys]) if len(keys) > 1 else F.col(keys[0]).isNull().cast("int")
    if df.filter(empty_key == 1).limit(1).count():
        raise LoadError(f"empty value in key {', '.join(keys)}")
    data = sorted(c for c in df.columns if c not in META)
    # to_json leaves out empty values, so a new column does not change the hash of rows that have nothing in it
    hashed = df.withColumn("_row_hash", F.sha2(F.to_json(F.struct(*data)), 256))
    latest = Window.partitionBy(*keys).orderBy(*[F.col(c).desc() for c in order_by if c in df.columns], F.col("_row_hash"))
    return (hashed.withColumn("_rank", F.row_number().over(latest)).filter("_rank = 1").drop("_rank")
            .withColumn("_run_id", F.lit(run_id)).withColumn("_loaded_at", F.current_timestamp()))


def merge_counts(before, last):
    """Fabric writes no new version when a merge changes nothing, so the last version can belong to an older load."""
    if last["version"] == before:
        return {"rows_inserted": 0, "rows_updated": 0, "rows_deleted": 0}
    done = last["operationMetrics"]
    return {f"rows_{what.lower()}": int(done[f"numTargetRows{what}"]) for what in ("Inserted", "Updated", "Deleted")}


def apply_source(spark, df, path, source, run_id):
    """Writes one source to its Delta table and returns the numbers for the log."""
    keys, full = split(source["key_columns"]), source["load_type"] == "full"
    rows_read = df.count()
    if full and rows_read == 0:
        raise LoadError("the source is empty, so the table was left as it is")
    rows = prepare(df, keys, [c for c in (source.get("watermark_column"), "_source_file") if c], run_id).cache()
    unique, new = rows.count(), []
    result = {"rows_read": rows_read, "duplicates": rows_read - unique}

    if not DeltaTable.isDeltaTable(spark, path):
        rows.write.format("delta").save(path)
        return {**result, "rows_inserted": unique, "rows_updated": 0, "rows_deleted": 0, "new_columns": None}

    table = DeltaTable.forPath(spark, path)
    new, gone, changed = compare_columns(columns_of(df), columns_of(table.toDF()))
    if gone:
        raise LoadError(f"column gone from the source: {', '.join(gone)}")
    if changed:
        raise LoadError(f"column has another type: {', '.join(changed)}")
    if new and source["on_new_column"] == "fail":
        raise LoadError(f"new column in the source: {', '.join(new)}")
    if new:
        types = columns_of(df)
        spark.sql(f"ALTER TABLE delta.`{path}` ADD COLUMNS ({', '.join(f'`{c}` {types[c]}' for c in new)})")
        table = DeltaTable.forPath(spark, path)

    merge = (table.alias("t").merge(rows.alias("s"), " AND ".join(f"t.`{k}` = s.`{k}`" for k in keys))
             .whenMatchedUpdateAll("t._row_hash <> s._row_hash").whenNotMatchedInsertAll())
    if full:  # a full load has every row, so whatever it lacks was deleted at the source
        merge = merge.whenNotMatchedBySourceDelete()
    before = table.history(1).collect()[0]["version"]
    merge.execute()
    return {**result, **merge_counts(before, table.history(1).collect()[0]), "new_columns": ", ".join(new) or None}
