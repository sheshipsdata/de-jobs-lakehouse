# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Land files (the "upstream system")
# MAGIC
# MAGIC In production, the jobs feed would drop a file into cloud storage every morning.
# MAGIC Free Edition only allows outbound internet to a short list of trusted sites, so
# MAGIC instead this notebook copies files from the repo's `data/` folder into the
# MAGIC landing volume, one at a time, like a daily drop.
# MAGIC
# MAGIC | mode | what it does |
# MAGIC |---|---|
# MAGIC | `next` | lands the next seed day that hasn't landed yet (use this daily, or in the job) |
# MAGIC | `all_seed` | lands every seed day at once |
# MAGIC | `chaos_bad_rows` | lands rows that break the silver expectations, plus one real update (AUTO CDC demo) |
# MAGIC | `chaos_schema_drift` | lands rows with a new column and a badly typed value |
# MAGIC | `status` | lists what has landed |
# MAGIC | `reset` | deletes everything in landing (then run a **full refresh** of the pipeline) |
# MAGIC
# MAGIC After landing files, run the pipeline. Auto Loader picks up only the new files.

# COMMAND ----------

import os
import shutil

dbutils.widgets.text("catalog", "ssd_jobs", "Catalog")
dbutils.widgets.dropdown("mode", "next",
                         ["next", "all_seed", "chaos_bad_rows", "chaos_schema_drift", "status", "reset"], "Mode")
catalog = dbutils.widgets.get("catalog").strip()
mode = dbutils.widgets.get("mode")

landing = f"/Volumes/{catalog}/landing/raw/jobs"
repo_data = os.path.abspath(os.path.join(os.getcwd(), "..", "data"))
seed_dir, chaos_dir = os.path.join(repo_data, "seed"), os.path.join(repo_data, "chaos")
assert os.path.isdir(seed_dir), f"Can't find {seed_dir}. Run this notebook from inside the repo's notebooks/ folder."
os.makedirs(landing, exist_ok=True)


def landed():
    return sorted(f for f in os.listdir(landing) if f.endswith(".jsonl"))


def land(src):
    dst = os.path.join(landing, os.path.basename(src))
    shutil.copyfile(src, dst)
    n = sum(1 for _ in open(src))
    print(f"landed {os.path.basename(src)} ({n} rows) -> {landing}")


seeds = sorted(os.path.join(seed_dir, f) for f in os.listdir(seed_dir) if f.endswith(".jsonl"))
chaos = {"chaos_bad_rows": "chaos_01_bad_rows.jsonl", "chaos_schema_drift": "chaos_02_schema_drift.jsonl"}

if mode == "next":
    todo = [s for s in seeds if os.path.basename(s) not in landed()]
    land(todo[0]) if todo else print("All seed days have landed. Nothing new today.")
elif mode == "all_seed":
    for s in seeds:
        if os.path.basename(s) not in landed():
            land(s)
elif mode in chaos:
    land(os.path.join(chaos_dir, chaos[mode]))
elif mode == "reset":
    for f in landed():
        os.remove(os.path.join(landing, f))
    print("Landing cleared. Run a FULL REFRESH of the pipeline so bronze forgets the old files.")

print("\nCurrently in landing:", landed() or "(nothing)")

# COMMAND ----------

# Hands the list of landed files to the next task when this runs in a job.
# Kept in its own cell: dbutils.notebook.exit() replaces the output of the cell it runs in,
# so the messages above would otherwise be hidden behind "Notebook exited".
dbutils.notebook.exit(",".join(landed()))
