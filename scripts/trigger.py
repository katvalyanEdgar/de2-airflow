"""Invoke inside the scheduler container; avoids shell-specific JSON quoting."""
import argparse
import json
import subprocess

from src.pipeline import checked_batch_id

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("batch_id")
args = parser.parse_args()
subprocess.run(["airflow", "dags", "trigger", "de2_product_pipeline", "--conf",
                json.dumps({"batch_id": checked_batch_id(args.batch_id)})], check=True)
