from pathlib import Path
import generate_sample_data as g
from rules import COLUMNS, RANGES, SENSOR_COLS, SENSOR_META


def test_schema_shape():
    assert len(COLUMNS) == 26 and len(SENSOR_META) == 21
    assert all(c in RANGES for c in COLUMNS)


def test_clean_generated_data_is_inside_ranges(tmp_path: Path):
    p = tmp_path / "t.txt"
    g.generate(p, n_units=5, seed=1, anomalies=False)
    for line in p.read_text().splitlines():
        vals = line.split()
        assert len(vals) == 26
        for c, v in zip(COLUMNS, vals):
            lo, hi = RANGES[c]
            assert lo <= float(v) <= hi, (c, v)
