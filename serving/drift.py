import math
import threading
from bisect import bisect_right
from collections import deque

import pandas as pd


class FeatureDriftMonitor:
    def __init__(
        self,
        profile: dict,
        window_size: int = 500,
        min_samples: int = 100,
        psi_threshold: float = 0.2,
    ) -> None:
        if window_size < 1:
            raise ValueError("window_size must be positive.")
        if min_samples < 1 or min_samples > window_size:
            raise ValueError("min_samples must be between 1 and window_size.")
        if psi_threshold <= 0:
            raise ValueError("psi_threshold must be positive.")

        self._features = profile.get("features", {})
        if not self._features:
            raise ValueError("The drift profile must define at least one feature.")

        for feature, definition in self._features.items():
            edges = definition.get("edges", [])
            proportions = definition.get("reference_proportions", [])
            if len(proportions) != len(edges) + 1:
                raise ValueError(f"Invalid reference bins for feature {feature!r}.")
            if any(not math.isfinite(float(edge)) for edge in edges):
                raise ValueError(f"Non-finite bin edge for feature {feature!r}.")
            if any(left >= right for left, right in zip(edges, edges[1:])):
                raise ValueError(f"Bin edges must be strictly increasing for {feature!r}.")
            if any(float(value) < 0 for value in proportions) or sum(proportions) <= 0:
                raise ValueError(f"Invalid reference proportions for feature {feature!r}.")

        self.window_size = window_size
        self.min_samples = min_samples
        self.psi_threshold = psi_threshold
        self._window: deque[tuple[int, ...]] = deque()
        self._counts = {
            feature: [0] * len(definition["reference_proportions"])
            for feature, definition in self._features.items()
        }
        self._lock = threading.RLock()

    @property
    def feature_names(self) -> list[str]:
        return list(self._features)

    def observe(self, frame: pd.DataFrame) -> dict:
        missing = set(self._features).difference(frame.columns)
        if missing:
            raise ValueError(f"Missing drift features: {sorted(missing)}")

        with self._lock:
            for row in frame[self.feature_names].itertuples(index=False, name=None):
                binned = tuple(
                    self._bin_index(feature, float(value))
                    for feature, value in zip(self.feature_names, row)
                )
                if len(self._window) == self.window_size:
                    old = self._window.popleft()
                    for feature, bin_index in zip(self.feature_names, old):
                        self._counts[feature][bin_index] -= 1
                self._window.append(binned)
                for feature, bin_index in zip(self.feature_names, binned):
                    self._counts[feature][bin_index] += 1
            return self.snapshot()

    def snapshot(self) -> dict:
        with self._lock:
            sample_count = len(self._window)
            ready = sample_count >= self.min_samples
            scores = {
                feature: self._psi(
                    self._features[feature]["reference_proportions"],
                    self._counts[feature],
                    sample_count,
                )
                if ready else float("nan")
                for feature in self.feature_names
            }
            return {
                "sample_count": sample_count,
                "ready": ready,
                "scores": scores,
                "drift_detected": {
                    feature: ready and score >= self.psi_threshold
                    for feature, score in scores.items()
                },
            }

    def _bin_index(self, feature: str, value: float) -> int:
        if not math.isfinite(value):
            raise ValueError(f"Non-finite value for drift feature {feature!r}.")
        return bisect_right(self._features[feature]["edges"], value)

    @staticmethod
    def _psi(reference: list[float], counts: list[int], sample_count: int) -> float:
        epsilon = 1e-6
        bins = len(reference)
        reference_total = sum(reference) + epsilon * bins
        current_total = sample_count + epsilon * bins
        score = 0.0
        for expected_count, actual_count in zip(reference, counts):
            expected = (float(expected_count) + epsilon) / reference_total
            actual = (actual_count + epsilon) / current_total
            score += (actual - expected) * math.log(actual / expected)
        return score
