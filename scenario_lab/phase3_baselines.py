"""
Phase 3 — simple, explainable baselines, scored walk-forward by month (never on data they saw).

  python phase3_baselines.py                    # needs >= 4 months of labels (3 train + 1 test)
  python phase3_baselines.py --min-train-months 1   # tiny samples only

Writes reports/phase3_baselines.md. Question it answers: do the scores mean anything at all?
"""

from __future__ import annotations

import argparse

from curate_fyers import md_table
from lab import live_code
from lab.dataset import load
from lab.models import calibration_table, summarize, walk_forward

REPORTS = live_code.LAB_DIR / "reports"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--min-train-months", type=int, default=3)
    a = ap.parse_args()
    labels, x, meta = load()
    oos = walk_forward(labels, x, a.min_train_months, with_lgbm=False)
    if oos.empty:
        print(f"not enough months: {labels['month'].nunique()} month(s), need > {a.min_train_months}")
        return 2
    s = summarize(oos, ["p_prior", "p_bucket", "p_logit"])
    lines = ["# Phase 3 — baseline models (walk-forward, out-of-sample)", "",
             f"Rows: {len(labels)} labelled entries, months {labels['month'].min()}..{labels['month'].max()}; "
             f"scored months: {', '.join(sorted(oos['month'].unique()))}. Target: win under **{meta['base_policy']}** "
             "after costs.", "",
             "- **auc**: 0.5 = coin flip, higher = ranks winners above losers.",
             "- **brier**: lower = better probabilities.",
             "- **top20_expectancy_pct**: average net % if you took only the best-scored 20 % each month.", "",
             md_table(s), "", "## Logistic calibration (predicted vs observed win rate)", "",
             md_table(calibration_table(oos["y_win"], oos["p_logit"]))]
    REPORTS.mkdir(parents=True, exist_ok=True)
    (REPORTS / "phase3_baselines.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(s.to_string(index=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
