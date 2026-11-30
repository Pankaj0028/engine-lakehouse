"""Single source of truth: schema, validation ranges, sensor metadata."""

OP_COLS = [f"op_setting_{i}" for i in range(1, 4)]
SENSOR_COLS = [f"sensor_{i}" for i in range(1, 22)]
COLUMNS = ["unit_id", "cycle"] + OP_COLS + SENSOR_COLS          # 26 fields per line
INT_COLS = ["unit_id", "cycle"]
NULL_TOKENS = ["NA", "NaN", "nan", "null", "NULL", ""]

# Generous physical ranges for C-MAPSS FD001 (single operating condition).
# NOTE: FD002/FD004 have 6 operating conditions -> widen op_setting_* and sensor ranges.
RANGES = {
    "unit_id": (1, 100000), "cycle": (1, 9999),
    "op_setting_1": (-0.01, 0.01), "op_setting_2": (-0.001, 0.001), "op_setting_3": (99, 101),
    "sensor_1": (500, 540), "sensor_2": (630, 660), "sensor_3": (1550, 1650),
    "sensor_4": (1350, 1470), "sensor_5": (13, 16), "sensor_6": (20, 23),
    "sensor_7": (540, 565), "sensor_8": (2380, 2395), "sensor_9": (8900, 9400),
    "sensor_10": (1.0, 1.6), "sensor_11": (45, 50), "sensor_12": (510, 530),
    "sensor_13": (2380, 2395), "sensor_14": (8000, 8400), "sensor_15": (8.0, 9.0),
    "sensor_16": (0.01, 0.06), "sensor_17": (380, 410), "sensor_18": (2380, 2395),
    "sensor_19": (95, 105), "sensor_20": (37, 40.5), "sensor_21": (22, 24),
}

MAX_QUARANTINE_RATE = 0.05          # critical DQ threshold
RUL_CAP = 125                       # common piece-wise RUL cap for C-MAPSS
FEATURE_SENSORS = [2, 3, 4, 7, 8, 9, 11, 12, 13, 14, 15, 17, 20, 21]   # informative sensors
AGG_AVG_COLS = [f"avg_{c}" for c in OP_COLS] + [f"avg_sensor_{s}" for s in FEATURE_SENSORS]
FACT_COLUMNS = (["reading_id", "engine_key", "date_key", "cycle"] + OP_COLS + SENSOR_COLS
                + ["rul", "cycle_pct", "life_stage", "batch_id"])

# (id, symbol, description, unit)
SENSOR_META = [
    (1, "T2", "Total temperature at fan inlet", "degR"),
    (2, "T24", "Total temperature at LPC outlet", "degR"),
    (3, "T30", "Total temperature at HPC outlet", "degR"),
    (4, "T50", "Total temperature at LPT outlet", "degR"),
    (5, "P2", "Pressure at fan inlet", "psia"),
    (6, "P15", "Total pressure in bypass-duct", "psia"),
    (7, "P30", "Total pressure at HPC outlet", "psia"),
    (8, "Nf", "Physical fan speed", "rpm"),
    (9, "Nc", "Physical core speed", "rpm"),
    (10, "epr", "Engine pressure ratio (P50/P2)", "--"),
    (11, "Ps30", "Static pressure at HPC outlet", "psia"),
    (12, "phi", "Ratio of fuel flow to Ps30", "pps/psi"),
    (13, "NRf", "Corrected fan speed", "rpm"),
    (14, "NRc", "Corrected core speed", "rpm"),
    (15, "BPR", "Bypass ratio", "--"),
    (16, "farB", "Burner fuel-air ratio", "--"),
    (17, "htBleed", "Bleed enthalpy", "--"),
    (18, "Nf_dmd", "Demanded fan speed", "rpm"),
    (19, "PCNfR_dmd", "Demanded corrected fan speed", "rpm"),
    (20, "W31", "HPT coolant bleed", "lbm/s"),
    (21, "W32", "LPT coolant bleed", "lbm/s"),
]
