import pandas as pd


def make_features(d: pd.DataFrame, type_map: dict) -> pd.DataFrame:
    out = pd.DataFrame(index=d.index)
    out["type_enc"] = d["type"].map(type_map)
    out["air_temp_k"] = d["air_temp_k"]
    out["process_temp_k"] = d["process_temp_k"]
    out["rpm"] = d["rpm"]
    out["torque_nm"] = d["torque_nm"]
    out["tool_wear_min"] = d["tool_wear_min"]
    out["temp_diff_k"] = d["process_temp_k"] - d["air_temp_k"]
    out["power_w"] = d["torque_nm"] * d["rpm"] * 2 * 3.141592653589793 / 60
    out["wear_torque"] = d["tool_wear_min"] * d["torque_nm"]
    return out
