"""Fleet readiness demo on sample data. No Spark needed.
Run: PYTHONPATH=src python examples/readiness_demo.py
Sample data is synthetic; thresholds are configurable defaults.
"""
import json
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "src"))
from ev_telematics.readiness import evaluate_readiness, readiness_pct

vehicles = json.loads(
    (pathlib.Path(__file__).parent / "sample_vehicles.json").read_text())
ready = deployed = 0
for v in vehicles:
    result = evaluate_readiness(v)
    print(v["vehicle_id"], "ready" if result["ready"] else
          f"not ready: {[k for k, ok in result['checks'].items() if not ok]}")
    ready += result["ready"] and not v["deployed"]
    deployed += bool(v["deployed"])
print(f"readiness = ({ready} ready + {deployed} deployed) / "
      f"{len(vehicles)} = {readiness_pct(ready, deployed, len(vehicles))}%")
