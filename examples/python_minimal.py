"""Smallest possible task: no dependencies, writes a list of records."""
import json
import os
import time

records = [{"url": f"https://example.com/item/{i}", "value": i, "at": time.time()} for i in range(3)]
with open(os.environ["KRAWLR_OUTPUT"], "w") as fh:
    json.dump(records, fh)
