"""Exporteur Prometheus du pipeline AgriData (bibliothèque standard uniquement).

Lit les rapports écrits par Silver, le DAG et l'entraînement, ainsi que la date du dernier commit
de chaque table Delta. Un fichier absent ou illisible n'expose simplement aucune métrique.
"""

import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

LAYERS = {
    "bronze": "delta/bronze/events",
    "silver": "delta/silver/measurements",
    "gold": "delta/gold/daily_parcel",
    "cube": "delta/gold/cube_irrigation",
    "recommendations": "delta/gold/irrigation_recommendations",
}


def read_json(path: Path) -> dict:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


def render(data: Path, max_reject_rate: float) -> str:
    lines: list[str] = []

    def metric(name: str, samples: list) -> None:
        if not samples:
            return
        lines.append(f"# TYPE {name} gauge")
        for labels, value in samples:
            rendered = ",".join(f"{k}={json.dumps(str(v))}" for k, v in labels.items())
            lines.append(f"{name}{{{rendered}}} {float(value)}" if rendered else f"{name} {float(value)}")

    summary = read_json(data / "reports/quality/silver-summary.json")
    if summary:
        totals = summary.get("totals", {})
        metric("agridata_silver_rows", [({"status": "read"}, totals.get("total", 0)),
                                        ({"status": "rejected"}, totals.get("rejected", 0))])
        metric("agridata_silver_reject_rate", [({}, summary.get("reject_rate", 0))])
        metric("agridata_silver_rule_rejects",
               [({"rule": k}, v) for k, v in totals.items() if k not in ("total", "rejected")])
    metric("agridata_reject_rate_threshold", [({}, max_reject_rate)])

    commits = []
    for layer, table in LAYERS.items():
        try:
            latest = max((f.stat().st_mtime for f in (data / table / "_delta_log").glob("*.json")), default=None)
        except OSError:
            latest = None
        if latest is not None:
            commits.append(({"layer": layer}, latest))
    metric("agridata_layer_last_commit_timestamp_seconds", commits)

    status = read_json(data / "reports/pipeline-status.json")
    metric("agridata_task_success", [({"task": k}, v["success"]) for k, v in status.items()])
    metric("agridata_task_last_run_timestamp_seconds", [({"task": k}, v["timestamp"]) for k, v in status.items()])

    ml = read_json(data / "reports/ml/metrics.json")
    metric("agridata_ml_metric", [({"name": k}, v) for k, v in ml.items()])
    return "\n".join(lines) + "\n"


class Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        if self.path != "/metrics":
            self.send_error(404)
            return
        body = render(Path(os.getenv("AGRIDATA_DATA_DIR", "/data")),
                      float(os.getenv("AGRIDATA_MAX_REJECT_RATE", "0.10"))).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args) -> None:
        pass


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", int(os.getenv("EXPORTER_PORT", "9105"))), Handler).serve_forever()
