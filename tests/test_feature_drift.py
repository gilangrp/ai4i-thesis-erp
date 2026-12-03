import math

import pandas as pd

from serving.drift import FeatureDriftMonitor


def test_psi_waits_for_minimum_samples_and_detects_a_shift():
    monitor = FeatureDriftMonitor(
        {
            "features": {
                "sensor": {
                    "edges": [0.0],
                    "reference_proportions": [0.5, 0.5],
                }
            }
        },
        window_size=4,
        min_samples=4,
        psi_threshold=0.2,
    )

    waiting = monitor.observe(pd.DataFrame({"sensor": [0.0, 0.0]}))
    assert waiting["ready"] is False
    assert math.isnan(waiting["scores"]["sensor"])

    balanced = monitor.observe(pd.DataFrame({"sensor": [1.0, 1.0]}))
    assert balanced["ready"] is True
    assert balanced["drift_detected"]["sensor"] is False

    shifted = monitor.observe(pd.DataFrame({"sensor": [1.0, 1.0]}))
    assert shifted["sample_count"] == 4
    assert shifted["scores"]["sensor"] >= 0.2
    assert shifted["drift_detected"]["sensor"] is True
