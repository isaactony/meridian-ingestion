# Saves one JSON document in staging, because a pipeline needs a hand-made connection for HTTP.
import requests

response = requests.get(url, timeout=60)  # noqa: F821
response.raise_for_status()
if not isinstance(response.json(), list):
    raise ValueError("expected a JSON list")
notebookutils.fs.put(f"{ROOT}/Files/staging/{run_id}/{source_name}/data.json", response.text, True)  # noqa: F821
print(len(response.json()), "rows")
