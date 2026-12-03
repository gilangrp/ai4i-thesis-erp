"""
FastAPI serving application for machine failure prediction.

By default, the model is loaded from the MLflow Model Registry using the
`models:/machine_failure_xgb@champion` alias. Set `IS_MODEL_FROM_MLFLOW=0` to load
the local model from `serving/model/model.ubj` and its accompanying metadata.

Development:  uvicorn serving.app:app --reload --port 8000 (from the repository root)
Production:   pm2 start ecosystem.config.js
"""
import json
import logging
import os
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

import mlflow
import mlflow.xgboost
import pandas as pd
import xgboost as xgb
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.middleware.cors import CORSMiddleware
from mlflow.tracking import MlflowClient
from prometheus_client import Counter, Gauge, Histogram, make_asgi_app
from pydantic import BaseModel, Field

from serving.drift import FeatureDriftMonitor
from serving.features import make_features

load_dotenv(Path(__file__).resolve().parent.parent / ".env")

log = logging.getLogger("uvicorn.error")
TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://127.0.0.1:5000")
MODEL_NAME = os.getenv("MLFLOW_MODEL_NAME", "machine_failure_xgb")
MODEL_ALIAS = os.getenv("MLFLOW_MODEL_ALIAS", "champion")
IS_MODEL_FROM_MLFLOW_VALUE = os.getenv("IS_MODEL_FROM_MLFLOW", "1")
if IS_MODEL_FROM_MLFLOW_VALUE not in {"0", "1"}:
    raise ValueError("IS_MODEL_FROM_MLFLOW must be either '1' or '0'.")
IS_MODEL_FROM_MLFLOW = IS_MODEL_FROM_MLFLOW_VALUE == "1"
LOCAL_MODEL_DIR = Path(__file__).resolve().parent / "model"
LOCAL_MODEL_PATH = LOCAL_MODEL_DIR / "model.ubj"
LOCAL_MODEL_METADATA_PATH = LOCAL_MODEL_DIR / "model_meta.json"
DRIFT_PROFILE_PATH = Path(os.getenv(
    "MFP_DRIFT_PROFILE",
    str(Path(__file__).resolve().parent.parent / "monitoring" / "reference_profile.json"),
))
DRIFT_WINDOW_SIZE = int(os.getenv("MFP_DRIFT_WINDOW_SIZE", "500"))
DRIFT_MIN_SAMPLES = int(os.getenv("MFP_DRIFT_MIN_SAMPLES", "100"))
DRIFT_PSI_THRESHOLD = float(os.getenv("MFP_DRIFT_PSI_THRESHOLD", "0.2"))
CORS_ORIGINS = [o.strip() for o in os.getenv("CORS_ORIGINS", "*").split(",") if o.strip()]

HTTP_REQUESTS = Counter(
    "mfp_http_requests_total",
    "Completed HTTP requests, excluding the Prometheus scrape endpoint.",
    ["method", "endpoint", "status_code"],
)
HTTP_REQUEST_DURATION = Histogram(
    "mfp_http_request_duration_seconds",
    "HTTP request duration in seconds.",
    ["method", "endpoint"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10),
)
HTTP_REQUESTS_IN_PROGRESS = Gauge(
    "mfp_http_requests_in_progress",
    "Number of HTTP requests currently being processed.",
)
MODEL_LOADED = Gauge("mfp_model_loaded", "Whether the serving model is loaded.")
PREDICTIONS = Counter(
    "mfp_predictions_total",
    "Successful predictions returned by the serving API.",
    ["prediction", "model_version"],
)
DRIFT_BASELINE_LOADED = Gauge(
    "mfp_drift_baseline_loaded",
    "Whether the reference profile for feature drift is loaded.",
)
DRIFT_WINDOW_SAMPLES = Gauge(
    "mfp_drift_window_samples",
    "Number of recent prediction rows in the feature drift window.",
)
DRIFT_READY = Gauge(
    "mfp_drift_ready",
    "Whether enough prediction rows are available for drift scoring.",
)
FEATURE_PSI = Gauge(
    "mfp_feature_psi",
    "Population Stability Index for a feature, compared with its reference profile.",
    ["feature"],
)
FEATURE_DRIFT_DETECTED = Gauge(
    "mfp_feature_drift_detected",
    "Whether a feature PSI is at or above the configured threshold.",
    ["feature"],
)

MODEL_LOADED.set(0)
DRIFT_BASELINE_LOADED.set(0)
DRIFT_WINDOW_SAMPLES.set(0)
DRIFT_READY.set(0)

try:
    drift_profile = json.loads(DRIFT_PROFILE_PATH.read_text(encoding="utf-8"))
    drift_monitor = FeatureDriftMonitor(
        drift_profile,
        window_size=DRIFT_WINDOW_SIZE,
        min_samples=DRIFT_MIN_SAMPLES,
        psi_threshold=DRIFT_PSI_THRESHOLD,
    )
    DRIFT_BASELINE_LOADED.set(1)
except (OSError, ValueError, KeyError) as exc:
    log.error("Feature drift monitoring is disabled: %s", exc)
    drift_monitor = None


# ----------------------------------------------------------------- model store
class ModelStore:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._state: dict | None = None

    def load(self) -> dict:
        if IS_MODEL_FROM_MLFLOW:
            mlflow.set_tracking_uri(TRACKING_URI)
            client = MlflowClient()
            mv = client.get_model_version_by_alias(MODEL_NAME, MODEL_ALIAS)
            # Load by version number so the model and its tags stay paired.
            model = mlflow.xgboost.load_model(f"models:/{MODEL_NAME}/{mv.version}")
            tags = mv.tags
            version = str(mv.version)
            run_id = mv.run_id
            source = "mlflow"
        else:
            model = xgb.XGBClassifier()
            model.load_model(str(LOCAL_MODEL_PATH))
            tags = json.loads(LOCAL_MODEL_METADATA_PATH.read_text(encoding="utf-8"))
            version = "local"
            run_id = tags.get("run_id")
            source = "local"

        features = tags["features"]
        type_map = tags["type_map"]
        if isinstance(features, str):
            features = json.loads(features)
        if isinstance(type_map, str):
            type_map = json.loads(type_map)

        state = {
            "model": model,
            "version": version,
            "features": features,
            "type_map": type_map,
            "threshold": float(tags["threshold"]),
            "variant": tags.get("variant"),
            "run_id": run_id,
            "source": source,
            "loaded_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        }
        with self._lock:
            self._state = state
        MODEL_LOADED.set(1)
        log.info("Loaded model from %s: %s v%s (%s), threshold=%.3f",
                 source, MODEL_NAME, state["version"], state["variant"], state["threshold"])
        return state

    def get(self) -> dict:
        with self._lock:
            st = self._state
        if st is None:
            raise HTTPException(503, "Model is not loaded. Check startup logs and model source configuration.")
        return st


store = ModelStore()


@asynccontextmanager
async def lifespan(_: FastAPI):
    try:
        store.load()
    except Exception as e:  # Keep the API running; /health reports model_loaded=false.
        log.error("Failed to load model: %s", e)
    yield


app = FastAPI(title="Machine Failure API", version="1.0.0", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS or ["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ----------------------------------------------------------------- schema
class Reading(BaseModel):
    type: Literal["L", "M", "H"] = Field(..., description="Product quality")
    air_temp_k: float = Field(..., ge=250, le=350, description="Air temperature [K]")
    process_temp_k: float = Field(..., ge=250, le=400, description="Process temperature [K]")
    rpm: int = Field(..., gt=0, le=10000, description="Rotational speed [rpm]")
    torque_nm: float = Field(..., ge=0, le=200, description="Torque [Nm]")
    tool_wear_min: int = Field(..., ge=0, le=1000, description="Tool wear [minutes]")

    model_config = {"json_schema_extra": {"examples": [{
        "type": "L", "air_temp_k": 300.5, "process_temp_k": 310.9,
        "rpm": 1500, "torque_nm": 55.0, "tool_wear_min": 215}]}}


class Prediction(BaseModel):
    prediction: int
    label: Literal["FAILURE", "NORMAL"]
    probability: float
    threshold: float
    model_version: str


class BatchRequest(BaseModel):
    items: list[Reading] = Field(..., min_length=1, max_length=1000)


def _predict(rows: list[Reading]) -> list[Prediction]:
    st = store.get()
    df = pd.DataFrame([r.model_dump() for r in rows])
    X = make_features(df, st["type_map"])[st["features"]]
    proba = st["model"].predict_proba(X)[:, 1]
    predictions = [
        Prediction(prediction=int(p >= st["threshold"]),
                   label="FAILURE" if p >= st["threshold"] else "NORMAL",
                   probability=round(float(p), 6), threshold=st["threshold"],
                   model_version=st["version"])
        for p in proba
    ]
    if drift_monitor is not None:
        snapshot = drift_monitor.observe(X)
        DRIFT_WINDOW_SAMPLES.set(snapshot["sample_count"])
        DRIFT_READY.set(int(snapshot["ready"]))
        for feature, psi in snapshot["scores"].items():
            FEATURE_PSI.labels(feature=feature).set(psi)
            FEATURE_DRIFT_DETECTED.labels(feature=feature).set(
                int(snapshot["drift_detected"][feature])
            )
    for prediction in predictions:
        PREDICTIONS.labels(
            prediction=str(prediction.prediction),
            model_version=prediction.model_version,
        ).inc()
    return predictions


# ----------------------------------------------------------------- endpoints
@app.middleware("http")
async def collect_http_metrics(request, call_next):
    if request.url.path == "/metrics":
        return await call_next(request)

    method = request.method
    start = time.perf_counter()
    status_code = 500
    HTTP_REQUESTS_IN_PROGRESS.inc()
    try:
        response = await call_next(request)
        status_code = response.status_code
        return response
    finally:
        route = request.scope.get("route")
        endpoint = getattr(route, "path", "unmatched")
        HTTP_REQUESTS.labels(
            method=method,
            endpoint=endpoint,
            status_code=str(status_code),
        ).inc()
        HTTP_REQUEST_DURATION.labels(method=method, endpoint=endpoint).observe(
            time.perf_counter() - start
        )
        HTTP_REQUESTS_IN_PROGRESS.dec()


app.mount("/metrics", make_asgi_app())


@app.get("/main")
def main_page():
    return FileResponse(Path(__file__).resolve().parent / "index.html")


@app.get("/banner-image.jpeg")
def banner_image():
    return FileResponse(Path(__file__).resolve().parent / "banner-image.jpeg")


@app.get("/health")
def health():
    try:
        st = store.get()
        return {
            "status": "ok", "model_loaded": True,
            "model_source": st["source"], "model_version": st["version"],
        }
    except HTTPException:
        return {"status": "degraded", "model_loaded": False}


@app.get("/model-info")
def model_info():
    st = store.get()
    return {
        "name": MODEL_NAME, "alias": MODEL_ALIAS if IS_MODEL_FROM_MLFLOW else None,
        "version": st["version"], "source": st["source"],
        "variant": st["variant"], "threshold": st["threshold"],
        "features": st["features"], "mlflow_run_id": st["run_id"],
        "loaded_at": st["loaded_at"],
        "tracking_uri": TRACKING_URI if IS_MODEL_FROM_MLFLOW else None,
    }


@app.post("/predict", response_model=Prediction)
def predict(reading: Reading):
    return _predict([reading])[0]


@app.post("/predict/batch", response_model=list[Prediction])
def predict_batch(req: BatchRequest):
    return _predict(req.items)


@app.post("/reload")
def reload_model():
    """Reload the model without restarting the API."""
    try:
        st = store.load()
    except Exception as e:
        raise HTTPException(502, f"Failed to load model: {e}")
    return {"status": "reloaded", "model_version": st["version"], "threshold": st["threshold"]}
