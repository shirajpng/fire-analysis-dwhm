"""
Evaluate the two mining jobs against baselines (read-only on the database).

    A. Fire events, one fire year (default 2023/24):
         ST-DBSCAN (mine_fire_events.py)  vs  space-only DBSCAN, a 1.5 km grid cell x day
         grouping, and HDBSCAN. Events, noise %, largest event, silhouette (same space and
         function as mine_fire_events.py), Adjusted Rand Index vs ST-DBSCAN.
         - full year: ST-DBSCAN, space-only DBSCAN (if its neighbour pairs fit), grid x day
         - subset of SUBSET_N consecutive detections from SUBSET_START (density kept, unlike a
           random sample): all of the above plus HDBSCAN, with ST-DBSCAN rerun on the subset
    B. District-month anomalies, test months (split = 'test'):
         the Isolation Forest is refitted exactly as in mine_district_anomalies.py and must
         reproduce the stored anomaly_score (else the script stops). Proxy label from MODIS
         Terra + Aqua, which the model never sees: MODIS z-score >= 3 and >= 10 MODIS
         detections in the district-month. Compared: Isolation Forest (all / high months only),
         z_n, dev_log_n (percentile rule), Local Outlier Factor on the same 14 features.
         ROC-AUC, average precision, precision / recall / lift when each flags the top 2% of
         test months; Isolation Forest over 5 seeds.

The proxy label is not ground truth: MODIS and VIIRS see the same fires, so agreement
measures consistency between sensors, not accuracy.

Everything runs in ONE read-only transaction (REPEATABLE READ, READ ONLY): nothing is
written to the database, not even meta.event_log. Fixed seeds; reruns give the same CSVs
for the same data. Outputs: mining_eval_results/*.csv and run_info.json (time, fact row
count, package versions, parameters). Rerun after every data refresh.

Usage:
    python controllers/evaluate_mining.py
    python controllers/evaluate_mining.py --fire-year 2023 --out mining_eval_results
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import shutil
import sys
import time
import warnings
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import psycopg2
import scipy
import sklearn
from scipy.spatial import cKDTree
from sklearn.cluster import DBSCAN, HDBSCAN
from sklearn.ensemble import IsolationForest
from sklearn.metrics import adjusted_rand_score, average_precision_score, roc_auc_score
from sklearn.neighbors import LocalOutlierFactor
from sklearn.preprocessing import StandardScaler

sys.path.insert(0, str(Path(__file__).resolve().parent))
import mine_district_anomalies as mda   # noqa: E402  (reused unchanged)
import mine_fire_events as mfe          # noqa: E402  (reused unchanged)

ROOT = Path(__file__).resolve().parents[1]
SEED = 42
STABILITY_SEEDS = [0, 1, 2, 3, 4]
FLAG_RATE = 0.02
SUBSET_START = 20240201          # date_key (Thai local) of the first subset detection
SUBSET_N = 50_000
MAX_SPACE_PAIRS = 50_000_000     # space-only DBSCAN on the full year only below this
MIN_FREE_GB = float(os.getenv("DWH_MIN_FREE_GB", "15"))
PROXY_Z, PROXY_MIN_N = 3.0, 10
MODIS = ("Terra", "Aqua")
LOF_NEIGHBORS = 20
TIMINGS: dict[str, list[float]] = {}   # seconds per method (run_info.json, not the CSVs: CSVs stay identical)


def check_disk(stage: str) -> None:
    free = shutil.disk_usage(Path.home()).free / 1e9
    print(f"[disk] {free:.1f} GB free before {stage}")
    if free < MIN_FREE_GB:
        raise SystemExit(f"only {free:.1f} GB free (< {MIN_FREE_GB}); stopping before {stage}")


# ---------------------------------------------------------------- A: fire events

def ari_pair(ref: np.ndarray, other: np.ndarray) -> tuple[float, float]:
    """ARI with (a) every noise point its own singleton cluster, (b) only points both cluster."""
    def singletons(lab):
        out = lab.astype(np.int64).copy()
        noise = out < 0
        out[noise] = out.max(initial=0) + 1 + np.arange(noise.sum())
        return out
    a = adjusted_rand_score(singletons(ref), singletons(other))
    both = (ref >= 0) & (other >= 0)
    b = adjusted_rand_score(ref[both], other[both]) if both.sum() > 1 else float("nan")
    return a, b


def describe(name: str, label: np.ndarray, pts: np.ndarray, ref: np.ndarray | None, seconds: float,
             note: str = "") -> dict:
    sizes = np.bincount(label[label >= 0]) if (label >= 0).any() else np.empty(0, dtype=int)
    sizes = sizes[sizes > 0]
    _, sil, exact = mfe.silhouette(pts, label, np.random.default_rng(SEED))
    row = dict(method=name, detections=len(label), events=len(sizes),
               noise_pct=round(100 * float((label < 0).mean()), 2),
               largest_event=int(sizes.max()) if len(sizes) else 0,
               median_event=float(np.median(sizes)) if len(sizes) else 0,
               silhouette=round(float(sil.mean()), 4) if len(sil) else None,
               silhouette_sampled=len(sil), silhouette_exact=int(exact.sum()), note=note)
    TIMINGS[name] = TIMINGS.get(name, []) + [round(seconds, 1)]
    if ref is not None:
        row["ari_noise_as_singletons"], row["ari_both_clustered"] = (round(v, 4) for v in ari_pair(ref, label))
    else:
        row["ari_noise_as_singletons"] = row["ari_both_clustered"] = 1.0
    return row


def grid_day(df: pd.DataFrame, eps_km: float, min_pts: int) -> np.ndarray:
    """Same 1.5 km UTM grid cell and same Thai local day; groups smaller than min_pts are noise."""
    cell = eps_km * 1000.0
    key = pd.DataFrame({"cx": np.floor(df.x / cell).astype(np.int64),
                        "cy": np.floor(df.y / cell).astype(np.int64), "d": df.date_key})
    gid = key.groupby(["cx", "cy", "d"], sort=True).ngroup().to_numpy()
    size = np.bincount(gid)
    label = np.where(size[gid] >= min_pts, gid, -1)
    return relabel(label)


def relabel(label: np.ndarray) -> np.ndarray:
    out = np.full(len(label), -1, dtype=np.int64)
    ok = label >= 0
    if ok.any():
        out[ok] = np.unique(label[ok], return_inverse=True)[1]
    return out


def space_only(pts: np.ndarray, min_pts: int) -> np.ndarray:
    """DBSCAN on the ground only, same radius (pts[:, :2] are in eps units)."""
    return relabel(DBSCAN(eps=1.0, min_samples=min_pts, algorithm="kd_tree").fit(pts[:, :2]).labels_)


def evaluate_events(cur, fire_year: int, out: Path) -> dict:
    eps_km, eps_days, min_pts = mfe.EPS_KM, mfe.EPS_DAYS, mfe.MIN_PTS
    df = mfe.read_year(cur, fire_year)
    print(f"\nA. fire year {fire_year}/{(fire_year + 1) % 100:02d}: {len(df):,} detections")
    info = dict(fire_year=fire_year, detections=len(df))

    def run_all(frame: pd.DataFrame, with_hdbscan: bool, scope: str) -> list[dict]:
        x, y, t = frame.x.to_numpy(), frame.y.to_numpy(), frame.epoch.to_numpy() / 86400.0
        rows = []
        t0 = time.perf_counter()
        ref, _, pts = mfe.st_dbscan(x, y, t, eps_km, eps_days, min_pts)
        rows.append(describe("ST-DBSCAN (1.5 km, 2 days, 3)", ref, pts, None, time.perf_counter() - t0))
        print(f"  [{scope}] ST-DBSCAN done")

        n_pairs = (cKDTree(pts[:, :2]).count_neighbors(cKDTree(pts[:, :2]), 1.0) - len(pts)) // 2
        info[f"{scope}_space_only_pairs"] = int(n_pairs)
        if n_pairs <= MAX_SPACE_PAIRS:
            check_disk(f"space-only DBSCAN ({scope}, {n_pairs:,} pairs)")
            t0 = time.perf_counter()
            lab = space_only(pts, min_pts)
            rows.append(describe("DBSCAN space only (1.5 km, 3)", lab, pts, ref, time.perf_counter() - t0,
                                 f"{n_pairs:,} neighbour pairs"))
            print(f"  [{scope}] space-only DBSCAN done ({n_pairs:,} pairs)")
        else:
            print(f"  [{scope}] space-only DBSCAN skipped: {n_pairs:,} pairs > {MAX_SPACE_PAIRS:,}")
            rows.append(dict(method="DBSCAN space only (1.5 km, 3)", detections=len(frame),
                             note=f"skipped: {n_pairs:,} neighbour pairs > {MAX_SPACE_PAIRS:,}"))

        t0 = time.perf_counter()
        lab = grid_day(frame, eps_km, min_pts)
        rows.append(describe("1.5 km grid cell x local day (>= 3)", lab, pts, ref, time.perf_counter() - t0))

        if with_hdbscan:
            check_disk(f"HDBSCAN ({scope})")
            t0 = time.perf_counter()
            hd = HDBSCAN(min_cluster_size=min_pts, min_samples=min_pts, algorithm="kd_tree").fit(pts)
            rows.append(describe("HDBSCAN (min cluster 3, min samples 3)", relabel(hd.labels_), pts, ref,
                                 time.perf_counter() - t0, "Euclidean in the scaled space-time"))
            print(f"  [{scope}] HDBSCAN done")
        return rows

    full = pd.DataFrame(run_all(df, with_hdbscan=False, scope="full_year"))
    full.insert(0, "scope", f"fire year {fire_year}/{(fire_year + 1) % 100:02d}")
    full.to_csv(out / "a_fire_events_full_year.csv", index=False)

    start = int(np.searchsorted(df.date_key.to_numpy(), SUBSET_START, side="left"))
    sub = df.iloc[start:start + SUBSET_N].reset_index(drop=True)
    info.update(subset_first_date_key=int(sub.date_key.iloc[0]), subset_last_date_key=int(sub.date_key.iloc[-1]),
                subset_detections=len(sub))
    part = pd.DataFrame(run_all(sub, with_hdbscan=True, scope="subset"))
    part.insert(0, "scope", f"{len(sub):,} consecutive detections {sub.date_key.iloc[0]}..{sub.date_key.iloc[-1]}")
    part.to_csv(out / "a_fire_events_subset.csv", index=False)
    print(full.drop(columns=["scope"]).to_string(index=False))
    print(part.drop(columns=["scope"]).to_string(index=False))
    return info


# ---------------------------------------------------------------- B: district anomalies

MODIS_SQL = """
SELECT f.location_key, f.date_key / 100 AS year_month, count(*) AS n_detections
  FROM dds.fact_active_fire f
  JOIN dds.dim_location l             USING (location_key)
  JOIN dds.dim_detection_flag q       USING (detection_flag_key)
  JOIN dds.dim_satellite_instrument s USING (satellite_key)
 WHERE l.in_thailand AND q.dq_pass AND s.satellite_code IN %s
 GROUP BY 1, 2
"""


def top_k_metrics(label: np.ndarray, score: np.ndarray, k: int) -> dict:
    order = np.lexsort((np.arange(len(score)), -score))   # highest first, ties by row order
    flagged = np.zeros(len(score), dtype=bool)
    flagged[order[:k]] = True
    tp = int((flagged & label).sum())
    base = label.mean()
    finite = np.where(np.isfinite(score), score, np.nanmin(score[np.isfinite(score)]) - 1)
    ties_at_cut = int((finite == finite[order[k - 1]]).sum())
    return dict(roc_auc=round(float(roc_auc_score(label, finite)), 4),
                average_precision=round(float(average_precision_score(label, finite)), 4),
                flagged=k, true_positives=tp, precision_at_2pct=round(tp / k, 4),
                recall_at_2pct=round(tp / int(label.sum()), 4), lift_at_2pct=round(tp / k / base, 2),
                scores_tied_at_cutoff=ties_at_cut), flagged


def evaluate_anomalies(cur, out: Path) -> dict:
    print("\nB. district-month anomalies")
    grid, ginfo = mda.build_grid(cur)
    df = mda.add_features(grid)
    df = df[df.n_prior_years >= 2].copy()
    df, _ = mda.add_ndvi_features(cur, df)
    train = (df.year_month < 202208).to_numpy()
    X = df[mda.FEATURES].to_numpy()

    # ---- reproduce the stored model exactly
    forest = IsolationForest(n_estimators=200, contamination=0.02, random_state=mda.SEED, n_jobs=-1).fit(X[train])
    df["score_if"] = forest.decision_function(X)
    cur.execute("SELECT location_key, year_month, anomaly_score::float8 AS stored FROM dds.ml_district_month_anomaly")
    stored = pd.DataFrame(cur.fetchall(), columns=["location_key", "year_month", "stored"])
    m = df[["location_key", "year_month", "score_if"]].merge(stored, how="outer", on=["location_key", "year_month"],
                                                             indicator=True)
    unmatched = int((m._merge != "both").sum())
    max_diff = float((m.score_if - m.stored).abs().max())
    tol = 1e-5 * max(1.0, float(m.stored.abs().max()))       # stored with 6 significant digits
    print(f"  reproduce stored anomaly_score: {len(stored):,} stored rows, {unmatched} unmatched, "
          f"max |diff| {max_diff:.2e} (tolerance {tol:.1e})")
    if unmatched or not max_diff <= tol:
        raise SystemExit("the refitted Isolation Forest does not reproduce dds.ml_district_month_anomaly."
                         "anomaly_score: rerun mine_district_anomalies.py on this data first; stopping")

    # ---- proxy label from MODIS (never a model input)
    cur.execute(MODIS_SQL, (MODIS,))
    modis = pd.DataFrame(cur.fetchall(), columns=["location_key", "year_month", "n_detections"])
    mg = grid[["location_key", "year_month"]].merge(modis, how="left", on=["location_key", "year_month"]).fillna(0)
    mg = mg.assign(n_in_pa=0, frp_sum_mw=0.0, frp_max_mw=0.0, n_night=0)
    mf = mda.add_features(mg)[["location_key", "year_month", "n_detections", "z_n"]]
    mf = mf.rename(columns={"n_detections": "modis_n", "z_n": "modis_z"})
    df = df.merge(mf, how="left", on=["location_key", "year_month"])
    df["proxy"] = (df.modis_z >= PROXY_Z) & (df.modis_n >= PROXY_MIN_N)

    modis_year = modis.assign(year=modis.year_month // 100).groupby("year").n_detections.sum()
    snpp_year = grid.assign(year=grid.year_month // 100).groupby("year").n_detections.sum()
    pd.DataFrame({"modis_terra_aqua": modis_year, "viirs_snpp": snpp_year}).fillna(0).astype(int) \
        .assign(modis_per_100_snpp=lambda d: (100 * d.modis_terra_aqua / d.viirs_snpp).round(1)) \
        .to_csv(out / "b_detections_by_year.csv")

    test = ~train
    t = df[test].reset_index(drop=True)
    y = t.proxy.to_numpy()
    k = int(round(FLAG_RATE * len(t)))
    print(f"  test months {len(t):,}, proxy-positive {int(y.sum())} ({100 * y.mean():.2f}%), top 2% = {k}")

    # ---- Local Outlier Factor (standardised on training months; novelty mode)
    scaler = StandardScaler().fit(X[train])
    Xs_train, Xs = scaler.transform(X[train]), scaler.transform(X)
    lof_info = dict(train_rows=int(train.sum()), unique_train_rows=int(len(np.unique(Xs_train, axis=0))))
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        lof_all = LocalOutlierFactor(n_neighbors=LOF_NEIGHBORS, novelty=True).fit(Xs_train)
        s_all = lof_all.score_samples(Xs[test])
    dup_warning = any("Duplicate" in str(w.message) for w in caught)
    unstable = dup_warning or not np.isfinite(s_all).all() or np.abs(s_all).max() > 1e6
    lof_info.update(duplicate_warning=dup_warning, nonfinite_scores=int((~np.isfinite(s_all)).sum()),
                    max_abs_score_all_rows=float(np.nanmax(np.abs(s_all[np.isfinite(s_all)]))))
    lof_u = LocalOutlierFactor(n_neighbors=LOF_NEIGHBORS, novelty=True).fit(np.unique(Xs_train, axis=0))
    s_unique = lof_u.score_samples(Xs[test])
    lof_info["max_abs_score_unique_rows"] = float(np.abs(s_unique).max())
    lof_info["unstable_on_all_rows"] = bool(unstable)
    lof_info["used"] = "unique training rows" if unstable else "all training rows"
    print(f"  LOF: {lof_info}")

    scores = {
        "Isolation Forest (stored model, seed 42)": -t.score_if.to_numpy(),
        "Isolation Forest, 'high' months only": np.where(t.dev_log_n >= 0, -t.score_if, -np.inf),
        "z_n (VIIRS z-score)": t.z_n.to_numpy(),
        "dev_log_n percentile rule": t.dev_log_n.to_numpy(),
        f"LOF, {lof_info['used']} ({LOF_NEIGHBORS} neighbours)": -(s_unique if unstable else s_all),
        f"LOF, {'all' if unstable else 'unique'} training rows (sensitivity)": -(s_all if unstable else s_unique),
    }
    rows, flagged_sets = [], {}
    for name, s in scores.items():
        mtr, flagged = top_k_metrics(y, np.asarray(s, dtype=float), k)
        rows.append(dict(method=name, **mtr))
        flagged_sets[name] = flagged
    res = pd.DataFrame(rows)
    res.insert(1, "test_months", len(t))
    res.insert(2, "proxy_positive", int(y.sum()))
    res.to_csv(out / "b_anomaly_metrics.csv", index=False)
    print(res.to_string(index=False))

    # ---- Isolation Forest seed stability
    seed_rows, seed_flags = [], {}
    for seed in STABILITY_SEEDS:
        f = IsolationForest(n_estimators=200, contamination=0.02, random_state=seed, n_jobs=-1).fit(X[train])
        s = -f.decision_function(X[test])
        mtr, flagged = top_k_metrics(y, s, k)
        seed_flags[seed] = flagged
        seed_rows.append(dict(seed=seed, **mtr))
    ref = flagged_sets["Isolation Forest (stored model, seed 42)"]
    jac = lambda a, b: (a & b).sum() / (a | b).sum()
    for r in seed_rows:
        r["jaccard_top2pct_vs_seed42"] = round(float(jac(seed_flags[r["seed"]], ref)), 4)
    stab = pd.DataFrame(seed_rows)
    pairwise = [jac(seed_flags[a], seed_flags[b]) for i, a in enumerate(STABILITY_SEEDS) for b in STABILITY_SEEDS[i + 1:]]
    summary = dict(seed="mean +- sd")
    for c in ("roc_auc", "average_precision", "precision_at_2pct", "recall_at_2pct"):
        summary[c] = f"{stab[c].mean():.4f} +- {stab[c].std(ddof=1):.4f}"
    summary["jaccard_top2pct_vs_seed42"] = f"pairwise mean {np.mean(pairwise):.4f} (min {np.min(pairwise):.4f})"
    stab = pd.concat([stab, pd.DataFrame([summary])], ignore_index=True)
    stab.to_csv(out / "b_isolation_forest_seeds.csv", index=False)
    print(stab.to_string(index=False))

    return dict(grid=ginfo, scored_rows=len(df), train_rows=int(train.sum()), test_rows=len(t),
                proxy_positive_test=int(y.sum()), proxy_rule=f"MODIS z >= {PROXY_Z} and >= {PROXY_MIN_N} MODIS detections",
                flagged_top2pct=k, reproduce=dict(stored_rows=len(stored), unmatched=unmatched, max_abs_diff=max_diff),
                lof=lof_info)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--fire-year", type=int, default=2023, help="fire year for part A (default 2023 = 2023/24)")
    ap.add_argument("--out", default=str(ROOT / "mining_eval_results"))
    ap.add_argument("--skip-a", action="store_true")
    ap.add_argument("--skip-b", action="store_true")
    args = ap.parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    check_disk("start")

    t0 = time.perf_counter()
    conn = psycopg2.connect(**mfe.DB)
    cur = conn.cursor()
    cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")   # one snapshot, no writes
    cur.execute("SELECT count(*) FROM dds.fact_active_fire")
    fact_rows = cur.fetchone()[0]
    cur.execute("""SELECT count(*) FROM dds.fact_active_fire f JOIN dds.dim_location l USING (location_key)
                    JOIN dds.dim_detection_flag q USING (detection_flag_key) WHERE l.in_thailand AND q.dq_pass""")
    thai_dq = cur.fetchone()[0]
    cur.execute("SELECT max(date_key) FROM dds.fact_active_fire")
    last_date = cur.fetchone()[0]
    print(f"fact_active_fire: {fact_rows:,} rows ({thai_dq:,} Thai dq_pass), last date_key {last_date}")

    run_info = dict(run_at_utc=datetime.now(timezone.utc).isoformat(timespec="seconds"),
                    fact_active_fire_rows=fact_rows, thai_dq_pass_rows=thai_dq, last_date_key=last_date,
                    versions=dict(python=platform.python_version(), numpy=np.__version__, pandas=pd.__version__,
                                  scipy=scipy.__version__, sklearn=sklearn.__version__),
                    params=dict(seed=SEED, stability_seeds=STABILITY_SEEDS, flag_rate=FLAG_RATE,
                                eps_km=mfe.EPS_KM, eps_days=mfe.EPS_DAYS, min_pts=mfe.MIN_PTS,
                                subset_start=SUBSET_START, subset_n=SUBSET_N, max_space_pairs=MAX_SPACE_PAIRS,
                                proxy_z=PROXY_Z, proxy_min_n=PROXY_MIN_N, lof_neighbors=LOF_NEIGHBORS))
    try:
        # B first: it stops early if the stored forest does not reproduce
        if not args.skip_b:
            run_info["district_anomalies"] = evaluate_anomalies(cur, out)
        if not args.skip_a:
            run_info["fire_events"] = evaluate_events(cur, args.fire_year, out)
            run_info["fire_event_seconds"] = TIMINGS
    finally:
        conn.rollback()
        conn.close()
    run_info["seconds"] = round(time.perf_counter() - t0)
    (out / "run_info.json").write_text(json.dumps(run_info, indent=2, default=str) + "\n")
    print(f"\nwrote {out}/ in {run_info['seconds']} s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
