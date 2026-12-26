"""Creates the whole project from any Fabric notebook on a capacity, with the notebook's own identity.

    import requests
    exec(requests.get("https://raw.githubusercontent.com/isaactony/meridian-ingestion/main/deploy/deploy.py").text)
    r = deploy()

It is safe to run again. Items are matched by name and updated in place, and existing data stays.
There are no secrets and no connections to create by hand.
"""
import base64
import json
import re
import struct
import time

import requests

REPO = "isaactony/meridian-ingestion"
WORKSPACE = "Meridian Ingestion"


# ---------------------------------------------------------------- building definitions (no Fabric needed)

def render(text, values):
    """Fills {{NAME}} placeholders, and refuses a text that still has one."""
    for key, value in values.items():
        text = text.replace("{{" + key + "}}", value)
    left = re.search(r"\{\{[A-Z_]+\}\}", text)
    if left:
        raise ValueError("unfilled placeholder: " + left.group())
    return text


def batches(sql):
    return [b.strip() for b in re.split(r"(?m)^GO\s*$", sql) if b.strip()]


def definition(path, text, fmt=None):
    part = {"path": path, "payload": base64.b64encode(text.encode()).decode(), "payloadType": "InlineBase64"}
    return {"parts": [part], **({"format": fmt} if fmt else {})}


def notebook(cells, parameters, pure_python=False, lakehouse=None):
    def cell(source, **metadata):
        return {"cell_type": "code", "metadata": metadata, "outputs": [], "execution_count": None,
                "source": source.strip("\n").splitlines(keepends=True)}
    metadata = {"language_info": {"name": "python"}}
    if pure_python:
        metadata.update({"kernel_info": {"name": "jupyter", "jupyter_kernel_name": "python3.11"},
                         "kernelspec": {"name": "jupyter", "display_name": "Jupyter"},
                         "microsoft": {"language": "python", "language_group": "jupyter_python"}})
    if lakehouse:
        metadata["dependencies"] = {"lakehouse": lakehouse}
    head = "\n".join(f'{name} = ""' for name in parameters)
    return json.dumps({"nbformat": 4, "nbformat_minor": 5, "metadata": metadata,
                       "cells": ([cell(head, tags=["parameters"])] if parameters else []) + [cell(c) for c in cells]})


# ---------------------------------------------------------------- talking to GitHub, Fabric and the warehouses

def raw(path, ref):
    r = requests.get(f"https://raw.githubusercontent.com/{REPO}/{ref}/{path}", timeout=60)
    r.raise_for_status()
    return r.content.decode("utf-8")


def bearer():
    return {"Authorization": "Bearer " + notebookutils.credentials.getToken("pbi")}  # noqa: F821 (exists in Fabric)


class Fabric:
    def __init__(self):
        import sempy.fabric as fabric
        self.client = fabric.FabricRestClient()
        self.ws = self.lookup("/v1/workspaces", WORKSPACE)
        if not self.ws:
            capacity = self.client.get(f"/v1/workspaces/{fabric.get_workspace_id()}").json()["capacityId"]
            self.ws = self.client.post("/v1/workspaces", json={"displayName": WORKSPACE, "capacityId": capacity}).json()["id"]

    def lookup(self, url, name):
        return next((i["id"] for i in self.client.get(url).json()["value"] if i["displayName"] == name), None)

    def finish(self, response, what):
        if response.status_code >= 300:
            raise RuntimeError(f"{what}: HTTP {response.status_code} {response.text[:400]}")
        while response.status_code == 202:
            time.sleep(3)
            state = requests.get(response.headers["Location"], headers=bearer(), timeout=60).json()
            if state.get("status") == "Failed":
                raise RuntimeError(f"{what}: {state.get('error')}")
            if state.get("status") == "Succeeded":
                return

    def ensure(self, kind, name, body=None):
        items = f"/v1/workspaces/{self.ws}/items"
        item = self.lookup(f"{items}?type={kind}", name)
        if item and body:
            self.finish(self.client.post(f"{items}/{item}/updateDefinition", json={"definition": body}), f"update {name}")
        elif not item:
            payload = {"displayName": name, "type": kind, **({"definition": body} if body else {})}
            self.finish(self.client.post(items, json=payload), f"create {name}")
            while not item:
                time.sleep(3)
                item = self.lookup(f"{items}?type={kind}", name)
        print(f"  {kind:<13}{name:<16}{item}")
        return item

    def run(self, item, timeout_s=3600):
        location = self.client.post(f"/v1/workspaces/{self.ws}/items/{item}/jobs/instances?jobType=Pipeline").headers["Location"]
        started = time.time()
        while time.time() - started < timeout_s:
            time.sleep(10)
            job = requests.get(location, headers=bearer(), timeout=60).json()
            if job.get("status") in ("Completed", "Failed", "Cancelled", "Deduped"):
                return {"status": job["status"], "seconds": round(time.time() - started),
                        "reason": (job.get("failureReason") or {}).get("message")}
        return {"status": "Timeout", "seconds": timeout_s, "reason": None}


class Warehouse:
    def __init__(self, server, name):
        self.server, self.name = server, name

    def query(self, sql, *values):
        import pyodbc
        token = notebookutils.credentials.getToken("https://database.windows.net/").encode("utf-16-le")  # noqa: F821
        with pyodbc.connect(f"Driver={{ODBC Driver 18 for SQL Server}};Server={self.server};Database={self.name};Encrypt=yes",
                            attrs_before={1256: struct.pack(f"<I{len(token)}s", len(token), token)}, autocommit=True) as c:
            cursor = c.execute(sql, *values)
            if not cursor.description:
                return []
            names = [d[0] for d in cursor.description]
            return [dict(zip(names, row)) for row in cursor.fetchall()]

    def script(self, sql):
        for batch in batches(sql):
            self.query(batch)


def drop_files(root, ref, folder):
    """Puts CSV files in the drop zone, the way the web shop does."""
    tree = requests.get(f"https://api.github.com/repos/{REPO}/git/trees/{ref}?recursive=1", timeout=60).json()["tree"]
    paths = [t["path"] for t in tree if t["path"].startswith(f"data/{folder}/") and t["path"].endswith(".csv")]
    for path in paths:
        notebookutils.fs.put(f"{root}/Files/landing/{path.split('/', 2)[2]}", raw(path, ref), True)  # noqa: F821
    print(f"  {len(paths)} files from data/{folder}")


def fill_erp(erp, drop_root, ref):
    """Creates the purchasing system. Tables that already have rows are left alone."""
    exec(raw("sources/erp.py", ref), globals())
    erp.script("IF SCHEMA_ID('erp') IS NULL EXEC('CREATE SCHEMA erp');")
    data = generate(raw("sources/products.csv", ref), raw("sources/stores.csv", ref))  # noqa: F821
    for table, columns in TABLES.items():  # noqa: F821
        exists = erp.query(f"SELECT 1 AS found WHERE OBJECT_ID('erp.{table}') IS NOT NULL")
        if exists and erp.query(f"SELECT TOP 1 1 AS found FROM erp.{table}"):
            continue
        names = [c.split()[0] for c in columns.replace("(10,2)", "").replace("(5,2)", "").split(", ")]
        rows = [tuple(None if v is None else str(v) for v in row) for row in data[table]]
        folder = f"{drop_root}/Files/erp_seed/{table}"
        spark.createDataFrame(rows, ", ".join(f"{n} string" for n in names)).coalesce(1).write.mode("overwrite").parquet(folder)  # noqa: F821
        url = folder.replace("abfss://", "https://onelake.dfs.fabric.microsoft.com/").replace("@onelake.dfs.fabric.microsoft.com", "")
        if not exists:
            erp.script(f"CREATE TABLE erp.{table} ({columns});")
        casts = ", ".join(f"CAST({c.split()[0]} AS {c.split(' ', 1)[1]}) AS {c.split()[0]}" for c in re.split(r", (?=[a-z_]+ )", columns))
        erp.query(f"INSERT INTO erp.{table} SELECT {casts} FROM OPENROWSET(BULK '{url}/*.parquet', FORMAT = 'PARQUET') AS r")
        print(f"  erp.{table}: {len(rows)} rows")


def attach(ref="main"):
    """Finds a deployed project again, for a new session."""
    f = Fabric()
    items = f"/v1/workspaces/{f.ws}/items"
    ids = {name: f.lookup(f"{items}?type={kind}", name) for kind, name in (
        ("Lakehouse", "lh_dropzone"), ("Lakehouse", "lh_bronze"), ("Warehouse", "wh_control"), ("DataPipeline", "pl_ingest"))}
    server = f.client.get(f"/v1/workspaces/{f.ws}/warehouses/{ids['wh_control']}").json()["properties"]["connectionString"]
    root, drop_root = (f"abfss://{f.ws}@onelake.dfs.fabric.microsoft.com/{ids[i]}" for i in ("lh_bronze", "lh_dropzone"))
    return {"fabric": f, "control": Warehouse(server, "wh_control"), "erp": Warehouse(server, "wh_erp"),
            "root": root, "drop_root": drop_root, "pipeline": ids["pl_ingest"], "ref": ref}


def deploy(ref="main"):
    f = Fabric()
    bronze, drop = f.ensure("Lakehouse", "lh_bronze"), f.ensure("Lakehouse", "lh_dropzone")
    control, erp = f.ensure("Warehouse", "wh_control"), f.ensure("Warehouse", "wh_erp")
    server = f.client.get(f"/v1/workspaces/{f.ws}/warehouses/{control}").json()["properties"]["connectionString"]
    root, drop_root = (f"abfss://{f.ws}@onelake.dfs.fabric.microsoft.com/{i}" for i in (bronze, drop))
    ctl, erp_wh = Warehouse(server, "wh_control"), Warehouse(server, "wh_erp")
    ctl.script(raw("sql/control.sql", ref))
    ctl.script(render(raw("sql/sources.sql", ref), {"REF": ref}))
    fill_erp(erp_wh, drop_root, ref)
    if not notebookutils.fs.exists(f"{drop_root}/Files/landing"):  # noqa: F821
        drop_files(drop_root, ref, "shop")

    where = f'ROOT = "{root}"\nCONTROL_SERVER = "{server}"\nCONTROL_DB = "wh_control"'
    home = {"default_lakehouse": bronze, "default_lakehouse_name": "lh_bronze", "default_lakehouse_workspace_id": f.ws}
    fetch = f.ensure("Notebook", "nb_fetch_http", definition("notebook-content.ipynb", notebook(
        [where, raw("notebooks/fetch_http.py", ref)], ["url", "source_name", "run_id"], pure_python=True), "ipynb"))
    apply = f.ensure("Notebook", "nb_apply_all", definition("notebook-content.ipynb", notebook(
        [where, raw("ingest/apply.py", ref), raw("ingest/staging.py", ref), raw("notebooks/apply_all.py", ref),
         "for result in main():\n    print(result)"], ["run_id", "run_started", "sources"], lakehouse=home), "ipynb"))
    f.ensure("DataPipeline", "pl_ingest", definition("pipeline-content.json", render(raw("pipelines/pl_ingest.json", ref), {
        "WORKSPACE_ID": f.ws, "SQL_ENDPOINT": server, "CONTROL_ID": control, "ERP_ID": erp, "BRONZE_ID": bronze,
        "DROPZONE_ID": drop, "FETCH_ID": fetch, "APPLY_ID": apply})))
    steps = render(raw("notebooks/walkthrough.py", ref), {"REF": ref}).split("# %%\n")[1:]
    if not f.lookup(f"/v1/workspaces/{f.ws}/items?type=Notebook", "nb_walkthrough"):  # an existing one holds your results
        f.ensure("Notebook", "nb_walkthrough", definition("notebook-content.ipynb", notebook(steps, [], lakehouse=home), "ipynb"))
    return attach(ref)


# ---------------------------------------------------------------- running it and checking the result

def ingest(r):
    """Runs the pipeline and shows what the log says about it."""
    before = {x["run_id"] for x in r["control"].query("SELECT DISTINCT run_id FROM ctl.run_log")}
    result = r["fabric"].run(r["pipeline"])
    print(f"pl_ingest {result['status']} after {result['seconds']} s")
    if result["reason"]:
        print(result["reason"])
    columns = {"source_name": 26, "status": 11, "rows_read": 11, "duplicates": 12, "rows_inserted": 15, "rows_updated": 14, "rows_deleted": 14, "watermark_to": 20}
    print("\n" + "".join(f"{name:<{width}}" for name, width in columns.items()))
    for x in r["control"].query("SELECT * FROM ctl.run_log ORDER BY source_name"):
        if x["run_id"] in before:
            continue
        print("".join(f"{'' if x[name] is None else str(x[name])[:19 if name == 'watermark_to' else 99]:<{width}}" for name, width in columns.items()))
        if x["new_columns"]:
            print(f"    new column: {x['new_columns']}")
        if x["error"]:
            print(f"    {x['step']} failed: {x['error'][:300]}")
    print()


def compare(r):
    """Compares every purchasing table with its bronze table, row by row. Empty lists mean they are equal."""
    print(f"{'bronze table':<26}{'source':>8}{'bronze':>8}{'missing':>9}{'extra':>7}")
    for s in r["control"].query("SELECT source_object, target_table FROM ctl.sources WHERE source_type = 'warehouse' ORDER BY target_table"):
        try:
            source = r["erp"].query(f"SELECT * FROM {s['source_object']}")
        except Exception as e:  # noqa: BLE001
            print(f"{s['target_table']:<26}can't read {s['source_object']}: {str(e).split('Server]')[-1][:60]}")
            continue
        names = sorted(source[0])
        bronze = spark.read.format("delta").load(f"{r['root']}/Tables/{s['target_table']}")  # noqa: F821
        if set(names) != {c for c in bronze.columns if c[0] != "_"}:
            print(f"{s['target_table']:<26}columns differ: {sorted(set(names) ^ {c for c in bronze.columns if c[0] != '_'})}")
            continue
        left = {tuple(str(x[n]) for n in names) for x in source}
        right = {tuple(str(x[n]) for n in names) for x in bronze.select(*names).collect()}
        print(f"{s['target_table']:<26}{len(source):>8}{bronze.count():>8}{len(left - right):>9}{len(right - left):>7}")
