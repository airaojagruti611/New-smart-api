"""
Phase 2b — Module 20 exit learning on the Fyers history (JOURNAL_FYERS_TEST_PLAN.md).

  python phase2b_exit_learning.py
  python phase2b_exit_learning.py --final-from 2026-09-01      # choose the locked final test period
  python phase2b_exit_learning.py --scopes ALL,LIVE_GATES --fields side,trend,vol_regime   # quicker
  python phase2b_exit_learning.py --rebuild-context            # recompute breadth / vol regime

Answers, per entry scope and market condition: which exit rule earns the most after costs on trades
it has NOT seen, compared with what runs LIVE today (ADAPTIVE_TSL), without cutting the rare +100 %
winners, drawdown within the limit?

  1. market context (G4)   breadth / sector breadth / 216-stock equal-weight index from every stock's
                           1-minute closes + each stock's volatility regime  -> data/context/
  2. periods (G8)          development = everything before --final-from; the final period (default:
                           the last 1-3 months) is NEVER used to choose: it is looked at once, only to
                           confirm what the development period validated (data/runs/final_lock.json)
  3. odds (G3)             live exit_probability estimates per rule x scope x bucket (development)
  4. calibration (G6)      odds from earlier development trades scored on later ones (Brier)
  5. verdicts (G1, G5)     live validate_candidate: holdout + walk-forward vs ADAPTIVE_TSL, per entry
                           scope ALL / LIVE_GATES / AI_TOP and per bucket; then the final-period check
  6. evidence (G7)         data/journal/backtest_evidence.sqlite3 (live journal schema, separate file)
                           + data/runs/<run_id>/manifest.json

Reads   data/labels/labels.parquet + parts/symbol=X/{results,prob}.parquet   (phase2_labels.py)
        data/candles/tf=1m (all stocks), data/models/oos_predictions.parquet (optional, AI_TOP)
Writes  reports/phase2b_exit_learning.md, reports/phase2b_{verdicts,exit_probability,calibration}.csv,
        reports/backtest_evidence.sqlite3 (copy), data/labels/exit_prob.parquet
Nothing here changes a live setting: a rule that passes becomes a PAPER-TEST candidate only.
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import platform
import shutil
import sys
import time
from pathlib import Path
from typing import Dict, List

import numpy as np
import pandas as pd

from curate_fyers import md_table
from lab import live_code, store
from lab import evidence as EV
from lab import market_context as MC
from lab.exit_learning import (CALIB_TARGETS, buckets, calibration_rows, confirm_final, estimates,
                               false_positive_note, final_status, verdicts)
from lab.labels import LIVE_POLICY, results_from_frame

DATA = live_code.DATA_DIR
LABELS = DATA / "labels"
PARTS = LABELS / "parts"
CONTEXT = DATA / "context"
RUNS = DATA / "runs"
JOURNAL = DATA / "journal"
REPORTS = live_code.LAB_DIR / "reports"
SCOPES = ("ALL", "LIVE_GATES", "AI_TOP")
CODE_FILES = ("phase2_labels.py", "phase2b_exit_learning.py", "lab/labels.py", "lab/adaptive.py",
              "lab/exit_learning.py", "lab/market_context.py", "lab/evidence.py")
LIVE_CODE_FILES = ("app/journal_engine/exit_replay.py", "app/journal_engine/exit_probability.py",
                   "app/journal_engine/recommendation.py", "app/adaptive_tsl.py")


def log(msg: str) -> None:
    print(msg, flush=True)


# ── context ─────────────────────────────────────────────────────────────

def candle_sig(symbols) -> str:
    h = hashlib.sha1()
    for s in symbols:
        for f in sorted(store.candle_dir("1m", s).glob("*.parquet")):
            st = f.stat()
            h.update(f"{s}/{f.name}:{st.st_size}:{int(st.st_mtime)};".encode())
    return h.hexdigest()


def market_context(rebuild: bool):
    syms = store.symbols_with_data("1m")
    sectors = MC.load_sectors()
    sig = candle_sig(syms)
    done = CONTEXT / "done.json"
    mf, vf = CONTEXT / "market_minutes.parquet", CONTEXT / "vol_regimes.parquet"
    if not rebuild and done.exists() and mf.exists() and vf.exists() \
            and json.loads(done.read_text(encoding="utf-8")).get("sig") == sig:
        return pd.read_parquet(mf), pd.read_parquet(vf), sectors, len(syms)
    log(f"building market context from {len(syms)} stocks' 1-minute candles ...")
    minutes, vol = MC.build(syms, lambda s: store.load("1m", s), sectors)
    CONTEXT.mkdir(parents=True, exist_ok=True)
    minutes.to_parquet(mf, index=False)
    vol.assign(date=pd.to_datetime(vol["date"])).to_parquet(vf, index=False)
    done.write_text(json.dumps({"sig": sig, "stocks": len(syms), "minutes": len(minutes)}), encoding="utf-8")
    return minutes, pd.read_parquet(vf), sectors, len(syms)


# ── periods / lock ──────────────────────────────────────────────────────

def default_final_from(dates: pd.Series) -> str:
    months = sorted({str(d)[:7] for d in dates})
    if len(months) < 2:
        return ""
    k = max(1, min(3, len(months) // 4))
    return f"{months[-k]}-01"


def record_final_look(final_from: str, settings_hash: str, run_id: str) -> dict:
    """data/runs/final_lock.json: when the final period was first looked at and by which settings.
    Looking again with DIFFERENT settings means the period is no longer untouched (flagged)."""
    p = RUNS / "final_lock.json"
    lock = json.loads(p.read_text(encoding="utf-8")) if p.exists() else {}
    if lock.get("final_from") != final_from:
        lock = {"final_from": final_from, "first_look_run": run_id, "looks": []}
    lock["looks"].append({"run_id": run_id, "settings_hash": settings_hash})
    hashes = list(dict.fromkeys(x["settings_hash"] for x in lock["looks"]))
    lock["untouched"] = len(hashes) == 1
    lock["settings_tried"] = len(hashes)
    RUNS.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(lock, indent=1), encoding="utf-8")
    return lock


# ── data ────────────────────────────────────────────────────────────────

def policy_frame(parts: List[Path], name: str) -> pd.DataFrame:
    """One rule across every stock: slim results joined with its probability labels."""
    res, prob = [], []
    for p in parts:
        r = pd.read_parquet(p / "results.parquet", filters=[("policy", "==", name)])
        if r.empty:
            continue
        res.append(r)
        if (p / "prob.parquet").exists():
            prob.append(pd.read_parquet(p / "prob.parquet", filters=[("policy", "==", name)])
                        .drop(columns=["policy", "entry_ts_ms"]))
    if not res:
        return pd.DataFrame()
    df = pd.concat(res, ignore_index=True).drop_duplicates("trade_id")
    if prob:
        df = df.merge(pd.concat(prob, ignore_index=True).drop_duplicates("trade_id"), on="trade_id", how="left")
    return df


def ai_top_ids(labels: pd.DataFrame, base: str) -> set:
    p = DATA / "models" / "oos_predictions.parquet"
    if not p.exists():
        return set()
    from lab.backtest import BTConfig, candidates
    try:
        return set(candidates(pd.read_parquet(p), labels, base, BTConfig())["AI"]["trade_id"])
    except Exception as e:                       # older predictions file: AI scope simply left out
        log(f"AI_TOP scope skipped: {e!r}")
        return set()


def code_hash() -> str:
    h = hashlib.sha1()
    for f in CODE_FILES:
        p = live_code.LAB_DIR / f
        if p.exists():
            h.update(p.read_bytes())
    for f in LIVE_CODE_FILES:
        p = live_code.LIVE_DIR / f
        if p.exists():
            h.update(p.read_bytes())
    return h.hexdigest()[:12]


def pct(x) -> str:
    return "-" if x is None or (isinstance(x, float) and not np.isfinite(x)) else f"{x * 100:.1f}%"


# ── main ────────────────────────────────────────────────────────────────

def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--baseline", default=LIVE_POLICY, help="rule every other rule is compared with")
    ap.add_argument("--final-from", help="first date of the locked final test period (default: last 1-3 months)")
    ap.add_argument("--scopes", default=",".join(SCOPES))
    ap.add_argument("--fields", default=",".join(MC.BUCKET_FIELDS))
    ap.add_argument("--min-samples", type=int, default=30, help="probability estimate marked sufficient from n")
    ap.add_argument("--min-bucket", type=int, default=100, help="smallest bucket (development trades) reported")
    ap.add_argument("--holdout", type=float, default=0.3)
    ap.add_argument("--min-holdout", type=int, default=30)
    ap.add_argument("--min-benefit", type=float, default=0.5, help="%% per trade a candidate must add")
    ap.add_argument("--max-dd-worsen", type=float, default=20.0)
    ap.add_argument("--wf-folds", type=int, default=4)
    ap.add_argument("--min-final", type=int, default=30, help="final-period trades needed to confirm")
    ap.add_argument("--rebuild-context", action="store_true")
    a = ap.parse_args()
    t0 = time.time()
    run_id = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    lp, mp = LABELS / "labels.parquet", LABELS / "labels_meta.json"
    if not lp.exists() or not mp.exists():
        log("no Phase 2 labels: run phase2_labels.py first")
        return 2
    labels = pd.read_parquet(lp).sort_values(["entry_ts_ms", "trade_id"]).reset_index(drop=True)
    meta = json.loads(mp.read_text(encoding="utf-8"))
    rules = {p["name"]: p for p in meta.get("policies", []) + meta.get("extra_rules", []) + meta.get("adaptive_rules", [])}
    notes: List[str] = []
    baseline = a.baseline
    if baseline not in rules:
        notes.append(f"{baseline} was not replayed (phase2 --no-adaptive or no context.parquet): "
                     f"baseline falls back to {meta['base_policy']}, NOT what runs live")
        baseline = meta["base_policy"]
    parts = [PARTS / f"symbol={s}" for s in sorted(labels["symbol"].unique()) if (PARTS / f"symbol={s}").exists()]
    if any(not (p / "prob.parquet").exists() for p in parts):
        log("some stocks have no prob.parquet (labelled by an older phase2): run phase2_labels.py again")
        return 2

    # 1. context
    minutes, vol, sectors, n_stocks = market_context(a.rebuild_context)
    e = MC.attach_market(labels, minutes, vol, sectors)
    # 2. periods
    final_from = a.final_from or default_final_from(labels["date"])
    dates = pd.to_datetime(labels["date"]).dt.strftime("%Y-%m-%d")
    is_final = (dates >= final_from).to_numpy() if final_from else np.zeros(len(labels), bool)
    dev = ~is_final
    if dev.sum() == 0:
        log(f"no development trades before {final_from}")
        return 2
    if not is_final.any():
        notes.append("no final test period (less than 2 months of data): development verdicts are not confirmed")
    cuts = MC.tercile_cuts(e[dev])
    ctx = MC.entry_context(e, cuts)
    fields = [f.strip() for f in a.fields.split(",") if f.strip() in MC.BUCKET_FIELDS]
    # 3. scopes
    gates = (labels["gate_htf_ok"].fillna(False).astype(bool) & labels["gate_volume_ok"].fillna(False).astype(bool)).to_numpy()
    ai_ids = ai_top_ids(labels, meta["base_policy"])
    scope_masks = {"ALL": np.ones(len(labels), bool), "LIVE_GATES": gates,
                   "AI_TOP": labels["trade_id"].isin(ai_ids).to_numpy()}
    want_scopes = [s.strip().upper() for s in a.scopes.split(",") if s.strip().upper() in scope_masks]
    if "AI_TOP" in want_scopes and not ai_ids:
        notes.append("AI_TOP scope empty: no Phase 4 out-of-sample predictions (run phase4_model.py)")
        want_scopes.remove("AI_TOP")
    cfg = {"holdout_frac": a.holdout, "min_holdout": a.min_holdout, "min_benefit_pct": a.min_benefit,
           "max_dd_worsen_pct": a.max_dd_worsen, "wf_folds": a.wf_folds}
    settings = {"baseline": baseline, "rules": rules, "scopes": want_scopes, "fields": fields,
                "terciles_from_development": cuts, "min_samples": a.min_samples, "min_bucket": a.min_bucket,
                "validation": cfg, "min_final": a.min_final, "final_from": final_from,
                "hold_min": meta.get("hold_min"), "half_spread_pct": meta.get("half_spread_pct")}
    settings_hash = hashlib.sha1(json.dumps(settings, sort_keys=True, default=str).encode()).hexdigest()[:12]

    # 4. per rule
    tid = labels["trade_id"]
    base_df = policy_frame(parts, baseline).set_index("trade_id").reindex(tid).reset_index()
    if base_df["net_pct"].isna().any():
        keep = base_df["net_pct"].notna().to_numpy()
        notes.append(f"{int((~keep).sum())} entries have no {baseline} result and are left out")
        dev &= keep
        is_final &= keep
    base_res = results_from_frame(base_df.fillna({"net_pct": 0.0}))
    est_rows, cal_rows, ver_rows = [], [], []
    names = [n for n in rules if n != baseline] + [baseline]
    for name in names:
        df = base_df if name == baseline else policy_frame(parts, name).set_index("trade_id").reindex(tid).reset_index()
        ok = df["net_pct"].notna().to_numpy()
        for scope in want_scopes:
            sm = scope_masks[scope] & ok
            d_mask = sm & dev
            ddf, dctx = df[d_mask].reset_index(drop=True), ctx[d_mask].reset_index(drop=True)
            if len(ddf):
                for row in estimates(ddf, dctx, fields, a.min_samples, a.min_bucket):
                    est_rows.append({"policy": name, "entry_scope": scope, **row,
                                     "first_entry_ts_ms": int(ddf["entry_ts_ms"].min()),
                                     "last_entry_ts_ms": int(ddf["entry_ts_ms"].max())})
                for row in calibration_rows(ddf, dctx, fields, a.min_samples):
                    cal_rows.append({"policy": name, "entry_scope": scope, **row})
            if name == baseline:
                continue
            res = results_from_frame(df.fillna({"net_pct": 0.0}))
            dev_idx = np.flatnonzero(d_mask)
            masks = [(b, m) for b, m in buckets(dctx, fields, a.min_bucket)]
            vs = verdicts({baseline: [base_res[i] for i in dev_idx], name: [res[i] for i in dev_idx]},
                          baseline, masks, scope, cfg)
            for v in vs:
                v["dev_status"] = v["status"]
                v["final"] = None
                if v["status"] == "VALIDATED" and is_final.any():
                    fm = sm & is_final
                    if v["bucket"] != "ALL":
                        f, val = v["bucket"].split("=", 1)
                        fm &= (ctx[f] == val).to_numpy()
                    idx = np.flatnonzero(fm)
                    v["final"] = confirm_final([res[i] for i in idx], [base_res[i] for i in idx], a.min_final)
                v["status"], v["action"] = final_status(v["dev_status"], v["final"])
                if v["final"]:
                    fz = v["final"]
                    v["text"] += (f" Final test period (from {final_from}, never used to choose): "
                                  f"{fz.get('mean_diff_pct')} % per trade over {fz.get('n')} trades, 95 % CI "
                                  f"{fz.get('ci95_lo')}..{fz.get('ci95_hi')} -> {fz['result']}. "
                                  f"Final action: {v['action']}.")
                ver_rows.append(v)
        log(f"{name}: done ({time.time() - t0:.0f}s)")
    lock = record_final_look(final_from, settings_hash, run_id) if is_final.any() else {}

    # 5. outputs
    REPORTS.mkdir(parents=True, exist_ok=True)
    est = pd.DataFrame(est_rows)
    est.to_parquet(LABELS / "exit_prob.parquet", index=False)
    est.to_csv(REPORTS / "phase2b_exit_probability.csv", index=False)
    cal = pd.DataFrame(cal_rows)
    cal.drop(columns=["brier_by_field"], errors="ignore").to_csv(REPORTS / "phase2b_calibration.csv", index=False)
    ver = pd.DataFrame([{k: v.get(k) for k in ("entry_scope", "bucket", "candidate", "baseline", "dev_status", "status",
                                                "action", "evidence_strength", "sample_size", "holdout_n",
                                                "expected_net_benefit_pct", "drawdown_impact_pct", "drawdown_ok")}
                        | {"t": (v.get("uncertainty") or {}).get("t"),
                           "ci95_lo": (v.get("uncertainty") or {}).get("ci95_lo"),
                           "ci95_hi": (v.get("uncertainty") or {}).get("ci95_hi"),
                           "wf_wins": (v.get("walk_forward") or {}).get("cand_fold_wins"),
                           "wf_folds": (v.get("walk_forward") or {}).get("folds"),
                           "final_result": (v.get("final") or {}).get("result"),
                           "final_mean_diff_pct": (v.get("final") or {}).get("mean_diff_pct"),
                           "final_n": (v.get("final") or {}).get("n"), "text": v["text"]}
                        for v in ver_rows])
    ver.to_csv(REPORTS / "phase2b_verdicts.csv", index=False)

    run_dir = RUNS / run_id
    dataset = {"entries": int(len(labels)), "development_entries": int(dev.sum()), "final_entries": int(is_final.sum()),
               "symbols": sorted(labels["symbol"].unique().tolist()), "first_date": str(labels["date"].min()),
               "last_date": str(labels["date"].max()), "final_from": final_from,
               "context_stocks": n_stocks, "context_minutes": int(len(minutes)),
               "breadth_known_pct": round(float(e["adv_pct"].notna().mean() * 100), 1),
               "vol_regime_known_pct": round(float((ctx["vol_regime"] != "UNKNOWN").mean() * 100), 1),
               "scope_sizes": {s: int(scope_masks[s].sum()) for s in want_scopes}}
    status_counts = ver.groupby(["entry_scope", "status"]).size().unstack(fill_value=0) if len(ver) else pd.DataFrame()
    summary = {"verdicts": int(len(ver)), "validated": int((ver["status"] == "VALIDATED").sum()) if len(ver) else 0,
               "dev_validated": int((ver["dev_status"] == "VALIDATED").sum()) if len(ver) else 0}
    manifest = {"run_id": run_id, "created_utc": run_id, "code_hash": code_hash(), "settings_hash": settings_hash,
                "python": sys.version.split()[0], "pandas": pd.__version__, "platform": platform.platform(),
                "settings": settings, "dataset": dataset, "summary": summary, "final_lock": lock, "notes": notes,
                "phase2_meta": meta}
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "manifest.json").write_text(json.dumps(manifest, indent=1, default=str), encoding="utf-8")

    quality = pd.read_csv(REPORTS / "fyers_quality.csv") if (REPORTS / "fyers_quality.csv").exists() else None
    ev_path = JOURNAL / "backtest_evidence.sqlite3"
    counts = EV.write(ev_path, {"run_id": run_id, "created_ms": int(time.time() * 1000), "bucket_fields": fields,
                                "settings": settings, "dataset": dataset, "summary": summary,
                                "manifest_path": str(run_dir.relative_to(live_code.LAB_DIR) / "manifest.json")},
                      ver_rows, [r for r in est_rows], quality, notes, rules)
    shutil.copyfile(ev_path, REPORTS / "backtest_evidence.sqlite3")

    lines = report(labels, e, ctx, est, cal, ver, status_counts, baseline, final_from, dataset, lock, notes, a,
                   want_scopes, counts, run_id, settings_hash)
    text = "\n".join(lines) + "\n"
    (REPORTS / "phase2b_exit_learning.md").write_text(text, encoding="utf-8")
    (run_dir / "phase2b_exit_learning.md").write_text(text, encoding="utf-8")
    log(f"verdicts={len(ver)} validated={summary['validated']} -> reports/phase2b_exit_learning.md, "
        f"data/journal/backtest_evidence.sqlite3 ({time.time() - t0:.0f}s)")
    return 0


def report(labels, e, ctx, est, cal, ver, status_counts, baseline, final_from, dataset, lock, notes, a,
           scopes, counts, run_id, settings_hash) -> List[str]:
    L = ["# Phase 2b — exit learning (Module 20) on the Fyers history", "",
         f"Run `{run_id}` (settings `{settings_hash}`). Entries: **{dataset['entries']}** across "
         f"{len(dataset['symbols'])} stocks, {dataset['first_date']} to {dataset['last_date']}.",
         f"Baseline (what runs live): **{baseline}**. Development period: before **{final_from or 'end'}** "
         f"({dataset['development_entries']} entries); locked final test period: from **{final_from or '-'}** "
         f"({dataset['final_entries']} entries), used once, only to confirm.",
         f"Market context from {dataset['context_stocks']} stocks' 1-minute closes: breadth known for "
         f"{dataset['breadth_known_pct']}% of entries, volatility regime for {dataset['vol_regime_known_pct']}%.",
         f"Entry scopes: " + ", ".join(f"{s} {dataset['scope_sizes'][s]}" for s in scopes) + ".", ""]
    if notes:
        L += ["**Notes**", ""] + [f"- {n}" for n in notes] + [""]
    if lock:
        L += [f"Final period first looked at by run `{lock.get('first_look_run')}`; "
              + ("still untouched by other settings." if lock.get("untouched")
                 else f"**{lock.get('settings_tried')} different settings have looked at it: treat its result as "
                      f"optimistic.**"), ""]

    L += ["## 1. Rules that passed (development verdict AND final-period confirmation)", ""]
    ok = ver[ver["status"] == "VALIDATED"] if len(ver) else ver
    if len(ok):
        L += [f"- {t}" for t in ok.sort_values("expected_net_benefit_pct", ascending=False)["text"]]
    else:
        L += [f"- None. No rule beat {baseline} out-of-sample by >= {a.min_benefit} % per trade with "
              f"sufficient evidence and then repeated it on the final period."]
    near = ver[(ver["dev_status"] == "VALIDATED") & (ver["status"] != "VALIDATED")] if len(ver) else ver
    if len(near):
        top = near.sort_values("expected_net_benefit_pct", ascending=False).head(15)
        L += ["", f"Passed the development test but NOT the final period ({len(near)}; not recommended; "
                  f"largest {len(top)} shown, all in reports/phase2b_verdicts.csv):", ""]
        for r in top.itertuples():
            fin = (f"{r.final_mean_diff_pct} % over {int(r.final_n)} trades"
                   if pd.notna(r.final_n) and r.final_n else "no final-period trades")
            L.append(f"- {r.entry_scope} / {r.bucket}: {r.candidate} (development +{r.expected_net_benefit_pct} "
                     f"%/trade; final {r.final_result}: {fin})")
    if len(ver):
        L += ["", false_positive_note(len(ver)), "",
              "Status per entry scope (all buckets and rules):", "", md_table(status_counts.reset_index())]

    L += ["", f"## 2. Every rule vs {baseline}, all entries (development period)", ""]
    if len(ver):
        allb = ver[(ver["bucket"] == "ALL")]
        L += [md_table(allb[["entry_scope", "candidate", "expected_net_benefit_pct", "ci95_lo", "ci95_hi", "t",
                             "wf_wins", "wf_folds", "drawdown_ok", "dev_status", "final_result", "status"]])]
    L += ["", "## 3. Odds per rule (Module 20 §4), development period, all entries", "",
          "P(stop) = fixed stop touched while held; +m before stop = +m % reached before the fixed stop on the "
          "whole path (independent of the trail); reach = reached while the rule held the trade; reversal / "
          "preserved = of trades with >= +20 % open profit, gave back >= half / kept >= half; "
          "+100 % share = share of net P&L that came from paths that reached +100 %.", ""]
    if len(est):
        t = est[(est["bucket"] == "ALL") & (est["entry_scope"] == "ALL")].copy()
        show = pd.DataFrame({"rule": t["policy"], "n": t["n"], "E[net %]": t["expected_net_pct"],
                             "E[net Rs]": t["expected_net_pnl"], "P(stop)": t["p_hit_fixed_stop"].map(pct),
                             "+20 before stop": t["p_before_20"].map(pct), "+40 before stop": t["p_before_40"].map(pct),
                             "reach +40": t["p_reach_40"].map(pct), "reach +100": t["p_reach_100"].map(pct),
                             "reversal": t["p_reversal_from_mfe"].map(pct),
                             "preserved": t["p_preserve_open_profit"].map(pct),
                             "worst 10% avg": t["downside_cvar10_pct"], "+100% share": t["exceptional_pnl_share"]})
        L += [md_table(show.sort_values("E[net %]", ascending=False))]
        L += ["", "Every bucket, scope and rule with 95 % intervals: reports/phase2b_exit_probability.csv."]

    L += ["", "## 4. Best rule per market condition (development holdout, ALL entries)", ""]
    if len(ver):
        b = ver[(ver["entry_scope"] == "ALL") & (ver["bucket"] != "ALL")]
        if len(b):
            best = b.loc[b.groupby("bucket")["expected_net_benefit_pct"].idxmax()]
            L += [md_table(best[["bucket", "candidate", "holdout_n", "expected_net_benefit_pct", "ci95_lo", "t",
                                 "evidence_strength", "dev_status", "final_result", "status"]]
                           .sort_values("expected_net_benefit_pct", ascending=False))]
            L += ["", "Positive numbers = the candidate beat the baseline in that condition. Only rows with "
                      "status VALIDATED are recommendations; the rest are leads to keep collecting on."]
    L += ["", "## 5. Are the odds reliable? (calibration, development: earlier 70 % -> later 30 %)", "",
          "Brier score: lower is better; 'climatology' = always predicting the later period's own rate. "
          "best field = the context field whose buckets predicted best (ALL = conditioning did not help).", ""]
    if len(cal):
        c = cal[cal["entry_scope"] == "ALL"][["policy", "target", "train_n", "test_n", "train_rate", "test_rate",
                                              "brier_uncond", "brier_climatology", "best_field", "brier_best"]]
        L += [md_table(c[c["target"].isin(CALIB_TARGETS)])]
    L += ["", "## 6. Evidence for the live journal", "",
          "data/journal/backtest_evidence.sqlite3 (copy: reports/backtest_evidence.sqlite3) — the live Module 20 "
          "tables, kept apart from the live trade_journal.sqlite3: " + ", ".join(f"{k} {v}" for k, v in counts.items())
          + ". Per-trade rows stay in data/labels/ (Parquet). Recommendations are never applied (applied = 0).",
          "", "## 7. Limits of this test", "",
          "- 1-minute bars: exits fill on the bar LOW then CLOSE, the trail never follows a bar HIGH (conservative).",
          "- No bid/ask depth: spread is modelled as a half-spread; slippage cannot be learned from history.",
          "- Options only for the stocks Fyers has; index options missing. Results do not transfer automatically.",
          "- Untraded option minutes are dropped; greeks are missing on some rows (adaptive rules re-weight).",
          "- Index direction is an equal-weight proxy of the stocks in data/candles (no NIFTY candles); "
          "no PCR / India VIX / order-book context.",
          "- PROFIT_LOCK runs on 2 lots (a 1-lot trade cannot split); its rupees are reported per lot.",
          "- The entry set can lose on its own; exit results are relative to the baseline.",
          "- A rule that passes here becomes a PAPER TEST candidate only, never a live change."]
    return L


if __name__ == "__main__":
    raise SystemExit(main())
