"""Generate a synthetic file in NASA C-MAPSS format (train_FD001.txt look-alike).

Use the real NASA file instead by copying it into data/landing/.
Injects a few anomalies (out-of-range, NA, duplicates, malformed rows) so the
validation + quarantine path is exercised.
"""
import argparse
import random
from pathlib import Path

from common import LANDING

# sensor_id: (baseline, noise_sd, end-of-life drift)
SENSORS = {
    1: (518.67, 0, 0), 2: (641.82, 0.5, 1.5), 3: (1589.7, 6, 30), 4: (1400.6, 9, 30),
    5: (14.62, 0, 0), 6: (21.6, 0.001, 0), 7: (554.36, 0.85, -3), 8: (2388.1, 0.07, 0.5),
    9: (9046, 22, 100), 10: (1.3, 0, 0), 11: (47.47, 0.27, 1.5), 12: (521.66, 0.74, -3),
    13: (2388.1, 0.07, 0.5), 14: (8138, 19, 100), 15: (8.44, 0.04, 0.2), 16: (0.03, 0, 0),
    17: (393, 1.5, 5), 18: (2388, 0, 0), 19: (100, 0, 0), 20: (39.0, 0.18, -0.6),
    21: (23.4, 0.1, -0.4),
}


def generate(path: Path, n_units=100, seed=42, anomalies=True):
    rng = random.Random(seed)
    rows = []
    for unit in range(1, n_units + 1):
        life = rng.randint(130, 360)
        for cyc in range(1, life + 1):
            frac = (cyc / life) ** 2
            toks = [str(unit), str(cyc),
                    f"{rng.uniform(-0.0087, 0.0087):.4f}", f"{rng.uniform(-0.0006, 0.0006):.4f}", "100.0"]
            for s in range(1, 22):
                base, sd, drift = SENSORS[s]
                toks.append(f"{base + drift * frac + rng.gauss(0, sd):.4f}")
            rows.append(toks)

    out = []
    for toks in rows:
        r = rng.random()
        if anomalies and r < 0.003:                       # out of range
            toks[rng.randint(5, 25)] = "99999.0"
        elif anomalies and r < 0.004:                     # missing value
            toks[rng.randint(5, 25)] = "NA"
        elif anomalies and r < 0.0045:                    # malformed (missing fields)
            toks = toks[:-3]
        out.append(toks)
        if anomalies and rng.random() < 0.0005:           # duplicate record
            out.append(list(toks))

    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w") as f:
        for toks in out:
            f.write(" ".join(toks) + "  \n")              # real C-MAPSS lines end with 2 spaces
    return len(out)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--units", type=int, default=100)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--out", default=str(LANDING / "train_FD001.txt"))
    ap.add_argument("--if-missing", action="store_true", help="skip if landing already has .txt files")
    a = ap.parse_args()
    if a.if_missing and any(Path(a.out).parent.glob("*.txt")):
        print("Landing zone already has data - skipping generation")
    else:
        n = generate(Path(a.out), a.units, a.seed)
        print(f"Generated {n} rows -> {a.out}")
