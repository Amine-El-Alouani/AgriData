import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "monitoring"))
import exporter  # noqa: E402


def test_exporter_exposes_pipeline_reports(tmp_path):
    quality = tmp_path / "reports/quality"
    quality.mkdir(parents=True)
    (quality / "silver-summary.json").write_text(json.dumps(
        {"totals": {"total": 100, "rejected": 4, "soil_temp_range": 4}, "reject_rate": 0.04}))
    log = tmp_path / "delta/bronze/events/_delta_log"
    log.mkdir(parents=True)
    (log / "00000000000000000000.json").write_text("{}")

    text = exporter.render(tmp_path, 0.10)

    assert "agridata_silver_reject_rate 0.04" in text
    assert 'agridata_silver_rule_rejects{rule="soil_temp_range"} 4.0' in text
    assert 'agridata_layer_last_commit_timestamp_seconds{layer="bronze"}' in text


def test_exporter_without_data_still_answers(tmp_path):
    assert "agridata_reject_rate_threshold 0.1" in exporter.render(tmp_path, 0.10)
