import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd

from serving.features import make_features


ROOT = Path(__file__).resolve().parents[1]
FEATURES = [
    "type_enc",
    "air_temp_k",
    "process_temp_k",
    "rpm",
    "torque_nm",
    "tool_wear_min",
    "temp_diff_k",
    "power_w",
    "wear_torque",
]
TYPE_MAP = {"L": 0, "M": 1, "H": 2}


def build_profile(csv_path: Path) -> dict:
    source = pd.read_csv(csv_path)
    raw = pd.DataFrame({
        "type": source["Type"],
        "air_temp_k": source["Air temperature [K]"],
        "process_temp_k": source["Process temperature [K]"],
        "rpm": source["Rotational speed [rpm]"],
        "torque_nm": source["Torque [Nm]"],
        "tool_wear_min": source["Tool wear [min]"],
    })
    engineered = make_features(raw, TYPE_MAP)[FEATURES].astype("float64")

    feature_profiles = {}
    quantiles = np.linspace(0.1, 0.9, 9)
    for feature in FEATURES:
        values = engineered[feature].to_numpy()
        edges = np.unique(np.quantile(values, quantiles)).tolist()
        counts, _ = np.histogram(values, bins=[-np.inf, *edges, np.inf])
        proportions = (counts / counts.sum()).tolist()
        feature_profiles[feature] = {
            "edges": edges,
            "reference_proportions": proportions,
        }

    return {
        "method": "population_stability_index",
        "reference_rows": len(engineered),
        "features": feature_profiles,
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Build an unlabeled reference feature profile for online PSI drift monitoring."
    )
    parser.add_argument(
        "--csv",
        type=Path,
        default=ROOT / "data" / "ai4i2020.csv",
        help="Reference CSV; the Machine failure target column is not used.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=ROOT / "monitoring" / "reference_profile.json",
        help="Path to write the feature-distribution profile.",
    )
    args = parser.parse_args()

    profile = build_profile(args.csv)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(profile, indent=2) + "\n", encoding="utf-8")
    print(f"Wrote {len(profile['features'])} feature profiles from {profile['reference_rows']} rows to {args.output}")


if __name__ == "__main__":
    main()
