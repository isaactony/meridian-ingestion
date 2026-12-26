# The scenarios of the article. Every '# %%' block becomes a cell of nb_walkthrough. Run them from the top, once.
# %%
import requests
REF = "{{REF}}"
exec(requests.get(f"https://raw.githubusercontent.com/isaactony/meridian-ingestion/{REF}/deploy/deploy.py").text)
r = attach(REF)
# %%
# Nothing changed at the sources, so nothing may change in bronze
ingest(r)
compare(r)
# %%
# 6 January: changes in the purchasing system, new shop files, and a file for 4 January that comes two days late
r["erp"].script(raw("sources/erp_changes.sql", REF))
drop_files(r["drop_root"], REF, "shop_late")
drop_files(r["drop_root"], REF, "shop_next")
ingest(r)
compare(r)
# %%
# A new table for the platform: one row in ctl.sources
r["control"].script(raw("sql/new_source.sql", REF))
ingest(r)
compare(r)
# %%
# Three unannounced changes: a renamed table, a dropped column and a new column
r["erp"].script(raw("sources/erp_breaks.sql", REF))
ingest(r)
compare(r)
# %%
# The purchasing team repairs the first two, and the same pipeline runs again
r["erp"].script(raw("sources/erp_repair.sql", REF))
ingest(r)
compare(r)
