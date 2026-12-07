"""
Phase 4 — LightGBM model: walk-forward vs the baselines, calibration, explanations, verdict,
then the final model trained on ALL months and saved for the live scorer (lab/ai_score.py).

  python phase4_model.py                      # needs >= 4 months of labels
  python phase4_model.py --min-train-months 6 # stricter

Writes data/models/oos_predictions.parquet     out-of-sample scores (used by the backtest)
       data/models/ai_<date>_<id>/          classifier.txt, regressor.txt, meta.json
       reports/phase4_model.md                  verdict + evidence

Verdict rules (all on out-of-sample months):
  LightGBM is ACCEPTED only if   auc >= logit auc + 0.01
                           and   top-20 % expectancy >= the best baseline's
                           and   top-20 % expectancy > 0 after costs   (otherwise: no tradable edge)
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json

import pandas as pd

from curate_fyers import md_table
from lab import live_code
from lab.dataset import MODELS, load
from lab.models import (by_group, calibration_table, importance, lgbm_fit, save, summarize, walk_forward)

REPORTS = live_code.LAB_DIR / "reports"


def verdict(s: pd.DataFrame) -> dict:
    r = s.set_index("model")
    g, lo = r.loc["p_lgbm"], r.loc["p_logit"]
    best_base_top = max(r.loc[m, "top20_expectancy_pct"] for m in ("p_prior", "p_bucket", "p_logit"))
    auc_ok = g["auc"] is not None and lo["auc"] is not None and g["auc"] >= lo["auc"] + 0.01
    top_ok = g["top20_expectancy_pct"] >= best_base_top
    edge = g["top20_expectancy_pct"] > 0
    if auc_ok and top_ok and edge:
        status, action = "ACCEPTED", "go to Phase 5: shadow scoring in the live pipeline (paper only)"
    elif auc_ok and top_ok:
        status, action = "BETTER_BUT_NO_EDGE", "do not trade from it; more data / features / exit rules first"
    else:
        status, action = "REJECTED", "keep the simple baseline; do not use LightGBM yet"
    return {"status": status, "action": action, "auc_ok": bool(auc_ok), "top20_ok": bool(top_ok),
            "positive_edge": bool(edge)}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--min-train-months", type=int, default=3)
    a = ap.parse_args()
    labels, x, meta = load()
    oos = walk_forward(labels, x, a.min_train_months, with_lgbm=True)
    if oos.empty:
        print(f"not enough months: {labels['month'].nunique()} month(s), need > {a.min_train_months}")
        return 2
    MODELS.mkdir(parents=True, exist_ok=True)
    oos.to_parquet(MODELS / "oos_predictions.parquet", index=False)
    s = summarize(oos, ["p_prior", "p_bucket", "p_logit", "p_lgbm"])
    v = verdict(s)

    final = lgbm_fit(x, labels["y_win"].astype(bool), labels["y_net_pct"], labels["month"])
    version = "ai_" + dt.datetime.now().strftime("%Y%m%d_%H%M") + "_" + hashlib.sha1(
        f"{len(labels)}{labels['entry_ts_ms'].max()}".encode()).hexdigest()[:6]
    folder = MODELS / version
    save(final, folder, {"model_version": version, "trained_at": dt.datetime.now().isoformat(),
                         "train_rows": len(labels), "train_months": sorted(labels["month"].unique()),
                         "symbols": sorted(labels["symbol"].unique()), "label_meta": meta,
                         "oos_summary": s.to_dict("records"), "verdict": v})
    imp = importance(final, x)

    lines = ["# Phase 4 — LightGBM vs baselines (walk-forward, out-of-sample)", "",
             f"## Verdict: **{v['status']}**", "", f"Recommended action: **{v['action']}**.", "",
             f"- LightGBM AUC beats logistic by >= 0.01: {v['auc_ok']}",
             f"- top-20 % expectancy >= best baseline: {v['top20_ok']}",
             f"- top-20 % expectancy positive after costs: {v['positive_edge']}", "",
             md_table(s), "",
             f"Model saved: `data/models/{version}/`, trained on all {len(labels)} rows; "
             f"base exit rule {meta['base_policy']}.", "",
             "## LightGBM calibration (predicted vs observed)", "",
             md_table(calibration_table(oos["y_win"], oos["p_lgbm"])), "",
             "## What drives the score (mean |SHAP|, final model)", "", md_table(imp), "",
             "## Does it work for every group? (LightGBM, out-of-sample)", "",
             md_table(by_group(oos, "p_lgbm", "side")), "", md_table(by_group(oos, "p_lgbm", "strike_offset")), "",
             md_table(by_group(oos, "p_lgbm", "symbol")), "", md_table(by_group(oos, "p_lgbm", "month"))]
    REPORTS.mkdir(parents=True, exist_ok=True)
    (REPORTS / "phase4_model.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    (MODELS / "LATEST").write_text(folder.name, encoding="utf-8")
    print(s.to_string(index=False))
    print(json.dumps(v))
    print(f"model -> {folder}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
