# Meridian Retail: metadata-driven ingestion in Microsoft Fabric

One pipeline loads every source that is listed in a control table. It reads tables from a purchasing system, CSV files from a web shop and a JSON document over HTTP, and writes each of them to its own Delta table. A new source is a new row in the control table, and the pipeline is not touched. Meridian Retail Co is made up, and so is the data.

![The sources, the pipeline, the control tables and the bronze lakehouse](images/architecture.png)

## What happened when it ran

Each row is one run of `pl_ingest` in Fabric. After every run, each purchasing table was compared with its bronze table, row by row.

| Situation | Sources loaded | Result |
| --- | --- | --- |
| First load | 10 of 10 | about 230,000 rows read, bronze equals the source |
| Changes of 6 January, a file that is two days late, a row saved late | 8 of 10 | all changes arrived, bronze equals the source |
| Nothing changed | 10 of 10 | 0 rows inserted, updated or deleted |
| One new row in `ctl.sources` | 11 of 11 | 60 promotions in a new table |
| A table renamed, a column dropped, a column added | 9 of 11 | the new column was added, the two broken sources kept their old tables and were named in the error |
| The two broken sources repaired | 11 of 11 | bronze equals the source again |

The two failures of 6 January came from a bug in this project, which also made an earlier run without changes fail for all ten sources. The code read the row counts of a merge from the table history, and Fabric writes no new version when a merge changes nothing. The data was right every time, but reading the counts failed. The bug is fixed and has a test, and the run without changes in the table above was made after the fix.

![The failed run names the two sources that did not load](images/failed_run.png)

A run took between 3 and 4¼ minutes. In the first one the copies took about half a minute side by side, and most of the rest was one Spark notebook starting and applying all sources. These are single runs on a small amount of data.

## The control tables

`ctl.sources` has one row per source.

| Column | Example | Meaning |
| --- | --- | --- |
| `source_type` | `warehouse`, `files`, `http` | which copy step is used |
| `source_object` | `erp.products`, `orders*.csv`, a URL | what is read |
| `load_type` | `incremental`, `full` | a full load also removes rows that are gone at the source |
| `key_columns` | `po_id,line_number` | what makes a row unique |
| `watermark_column` | `modified_at` | how changed rows are found in a table |
| `overlap_minutes` | `60` | how far to read back, for rows that were saved late |
| `on_new_column` | `add`, `fail` | what to do with a column that was not there before |
| `enabled` | `1` | switches a source on or off |

`ctl.run_log` gets one row per source and run, with the row counts or the error. Rows are only ever added, so parallel loads can't get in each other's way. The view `ctl.sources_to_load` reads the last successful load from that log. A failed source therefore starts again from where it last succeeded, without anything to reset.

## What is in here

| Folder | Contents |
| --- | --- |
| `sql/` | the control tables, the ten sources and the row that adds the eleventh |
| `pipelines/pl_ingest.json` | the pipeline, without any table name or ID in it |
| `ingest/` | the checks and the merge, in PySpark |
| `notebooks/` | the notebooks the pipeline calls, and the steps of the walkthrough |
| `sources/`, `data/` | the made-up purchasing system, the web shop files and the changes made to them |
| `tests/` | the merge on local Spark, and checks of the pipeline definition |

## Run it

**In Fabric.** Run this in any notebook on a capacity. It creates the workspace `Meridian Ingestion` with everything in it, and does the first load. There are no secrets and no connections to set up.

```python
import requests
exec(requests.get("https://raw.githubusercontent.com/isaactony/meridian-ingestion/main/deploy/deploy.py").text)
r = deploy()
ingest(r)
compare(r)
```

Then run the cells of `nb_walkthrough` from the top. Run each of them once, because they change the sources.

**On your own machine.** The tests need Java 17 or 21.

```bash
pip install -r requirements-dev.txt
pytest tests
```

GitHub Actions runs the same tests on every pull request. The pipeline and the T-SQL need Fabric, so there they are only checked for their form.

## Good to know

- **An incremental load does not see deleted rows.** Only a full load does. Use `full` for small tables where rows can disappear.
- **A source with a missing column stops completely.** Its table stays as it was until somebody repairs the source or changes the table.
- **The control table is as powerful as the pipeline.** Its values become part of a query, so only people who may change the pipeline should be able to write to it.
- **Staging files are kept.** Each run leaves its files under `Files/staging/<run id>`, which helps when something is wrong. Nothing here removes old ones yet.
- **The control tables are in a warehouse.** A pipeline can read one without a connection made by hand. With a Fabric SQL database the same definition failed with error 2015.
