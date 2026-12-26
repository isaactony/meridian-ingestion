# Runs once per pipeline run, after all copies. One broken source never stops the others.
import json
import struct
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import pyodbc


def files_in(folder):
    if not notebookutils.fs.exists(folder):  # noqa: F821
        return []
    found = []
    for item in notebookutils.fs.ls(folder):  # noqa: F821
        found += files_in(item.path) if item.isDir else [item.path]
    return [p for p in found if not p.split("/")[-1].startswith("_")]


def connect():
    token = notebookutils.credentials.getToken("https://database.windows.net/").encode("utf-16-le")  # noqa: F821
    return pyodbc.connect(f"Driver={{ODBC Driver 18 for SQL Server}};Server={CONTROL_SERVER};Database={CONTROL_DB};Encrypt=yes",  # noqa: F821
                          attrs_before={1256: struct.pack(f"<I{len(token)}s", len(token), token)}, autocommit=True)


def load_one(source):
    folder = f"{ROOT}/Files/staging/{run_id}/{source['source_name']}"  # noqa: F821
    try:
        df = read_staged(spark, source, folder, files_in(folder))  # noqa: F821
        if df is None:
            if source["load_type"] == "full":
                raise LoadError("nothing arrived in staging")  # noqa: F821
            result, high = {"rows_read": 0, "duplicates": 0, "rows_inserted": 0, "rows_updated": 0, "rows_deleted": 0}, None
        else:
            result = apply_source(spark, df, f"{ROOT}/Tables/{source['target_table']}", source, run_id)  # noqa: F821
            column = source.get("watermark_column")
            high = df.agg({column: "max"}).collect()[0][0] if column else None
        if source["source_type"] == "files":
            high = datetime.fromisoformat(run_started[:19])  # noqa: F821
        return {"source_name": source["source_name"], "status": "Succeeded", "watermark_to": high, "error": None, **result}
    except Exception as e:  # noqa: BLE001 (whatever goes wrong belongs in the log)
        return {"source_name": source["source_name"], "status": "Failed", "error": str(e).split("\n")[0][:3900]}


def log(results):
    columns = ["rows_read", "duplicates", "rows_inserted", "rows_updated", "rows_deleted", "new_columns", "watermark_to", "error"]
    with connect() as c:
        for r in results:
            c.execute(f"INSERT INTO ctl.run_log (run_id, source_name, step, status, logged_at, {', '.join(columns)}) "
                      f"VALUES (?, ?, 'apply', ?, ?, {', '.join('?' * len(columns))})",
                      run_id, r["source_name"], r["status"], datetime.now(timezone.utc).replace(tzinfo=None),  # noqa: F821
                      *[r.get(k) for k in columns])


def main():
    with connect() as c:
        broken = {r[0] for r in c.execute("SELECT source_name FROM ctl.run_log WHERE run_id = ? AND status = 'Failed'", run_id)}  # noqa: F821
    todo = [s for s in json.loads(sources) if s["source_name"] not in broken]  # noqa: F821
    with ThreadPoolExecutor(4) as pool:
        results = list(pool.map(load_one, todo))
    log(results)
    return results
