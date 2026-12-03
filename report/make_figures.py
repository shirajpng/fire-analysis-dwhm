"""
Figures and numbers for the final report (report/final_report.tex).

Reads the running warehouse (read-only), reuses the feature code of the two
mining jobs, and writes report/figures/*.svg and report/results.json.

    pip install -r report/requirements.txt
    python report/make_figures.py                # about 15 minutes
    python report/make_figures.py --plots-only   # redraw from results.json
"""

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import psycopg2
import shap
from scipy.sparse import coo_matrix
from scipy.sparse.csgraph import connected_components
from scipy.spatial import cKDTree
from scipy.stats import spearmanr
from sklearn.ensemble import IsolationForest
from sklearn.metrics import confusion_matrix, roc_auc_score
from sklearn.tree import DecisionTreeClassifier, export_text

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "controllers"))
import mine_district_anomalies as mda   # noqa: E402
import mine_fire_events as mfe          # noqa: E402

OUT = ROOT / "report" / "figures"
OUT.mkdir(parents=True, exist_ok=True)
RES: dict = {}
SWEEP_YEAR = 2023
plt.rcParams.update({"font.family": "serif", "font.size": 8, "axes.spines.top": False,
                     "axes.spines.right": False, "figure.dpi": 150})
W1 = 3.4   # one IEEE column, inches


def save(fig, name):
    fig.tight_layout()
    fig.savefig(OUT / f"{name}.svg")
    plt.close(fig)
    print("wrote", name)


def timed(f, *a, **k):
    t = time.perf_counter()
    r = f(*a, **k)
    return r, time.perf_counter() - t


# ---------------------------------------------------------------- architecture
def fig_architecture():
    fig, ax = plt.subplots(figsize=(7.0, 1.4))
    ax.axis("off")
    boxes = [("Sources\nFIRMS, GADM,\nWDPA, NDVI", 0.0),
             ("Extraction\nraw files +\nmanifest", 1.0),
             ("Staging (ETL)\nclean, dedupe,\nlocate, SCD2", 2.0),
             ("Warehouse\nstar schema\n(PostGIS)", 3.0),
             ("Mining\nST-DBSCAN,\nIsolation Forest", 4.0),
             ("Results\nml_* tables,\nOLAP queries", 5.0)]
    for text, x in boxes:
        ax.add_patch(plt.Rectangle((x + 0.05, 0.2), 0.8, 0.6, fill=False, lw=0.8))
        ax.text(x + 0.45, 0.5, text, ha="center", va="center", fontsize=7)
        if x < 5:
            ax.annotate("", xy=(x + 1.05, 0.5), xytext=(x + 0.85, 0.5),
                        arrowprops=dict(arrowstyle="->", lw=0.8))
    ax.text(3.0, 0.02, "Airflow DAG runs every step daily; each step logs to meta.event_log",
            ha="center", fontsize=7, style="italic")
    ax.set_xlim(0, 6)
    ax.set_ylim(0, 0.9)
    save(fig, "architecture")


# ---------------------------------------------------------------- task 2 data
def anomaly_frame(cur):
    cur.connection.rollback()
    cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
    grid, _ = mda.build_grid(cur)
    df = mda.add_features(grid)
    df = df[df.n_prior_years >= 2].copy()
    df, _ = mda.add_ndvi_features(cur, df)
    cur.connection.rollback()
    return df.reset_index(drop=True)


def fit_forest(X, train, n=200, contamination=0.02, max_samples="auto", features=None):
    f = IsolationForest(n_estimators=n, contamination=contamination, max_samples=max_samples,
                        random_state=mda.SEED, n_jobs=-1).fit(X[train])
    return f, f.decision_function(X)


def anomaly_experiments(cur):
    df = anomaly_frame(cur)
    X = df[mda.FEATURES].to_numpy()
    train = (df.year_month < 202208).to_numpy()
    test = ~train
    forest, score = fit_forest(X, train)
    flag = score < 0
    rule = ((df.z_n >= 3) & (df.n_detections >= 10)).to_numpy()
    RES["anomaly"] = dict(rows=len(df), train=int(train.sum()), test=int(test.sum()),
                          flagged=int(flag.sum()), flagged_test=int(flag[test].sum()),
                          flagged_high=int((flag & (df.dev_log_n >= 0)).sum()),
                          auc_rule_test=round(roc_auc_score(rule[test], -score[test]), 3),
                          rule_test=int(rule[test].sum()))

    # Convergence curve (stand-in for a loss curve)
    ref = fit_forest(X, train, n=1000)[1]
    ns = [10, 25, 50, 100, 200, 400]
    conv = []
    for n in ns:
        s = fit_forest(X, train, n=n)[1]
        conv.append((n, spearmanr(s, ref)[0], roc_auc_score(rule[test], -s[test])))
    RES["convergence"] = [dict(n=n, rho=round(r, 4), auc=round(a, 4)) for n, r, a in conv]

    # Hyperparameter grid
    grid = []
    for n in (100, 200, 400):
        for ms in ("auto", 1024, 4096):
            for c in (0.01, 0.02, 0.05):
                s = fit_forest(X, train, n=n, contamination=c, max_samples=ms)[1]
                grid.append(dict(n_estimators=n, max_samples=str(ms), contamination=c,
                                 test_flag_share=round(float((s[test] < 0).mean()), 4),
                                 auc_rule=round(roc_auc_score(rule[test], -s[test]), 4),
                                 rho_ref=round(spearmanr(s, ref)[0], 4)))
    RES["hyper_grid"] = grid

    # Rolling-origin cross-validation (train on everything before, test the next fire year)
    cv = []
    for cut in (201908, 202008, 202108, 202208, 202308, 202408):
        tr = (df.year_month < cut).to_numpy()
        te = ((df.year_month >= cut) & (df.year_month < cut + 100)).to_numpy()
        s = fit_forest(X, tr)[1]
        cv.append(dict(test_year=f"{cut // 100}/{(cut // 100 + 1) % 100:02d}", train_rows=int(tr.sum()),
                       test_rows=int(te.sum()), test_flag_share=round(float((s[te] < 0).mean()), 4),
                       auc_rule=round(roc_auc_score(rule[te], -s[te]), 4) if rule[te].any() else None))
    RES["rolling_cv"] = cv

    # Baselines
    nondvi = [f for f in mda.FEATURES if "ndvi" not in f]
    s_nondvi = fit_forest(df[nondvi].to_numpy(), train)[1]
    z_thr = np.quantile(df.z_n[train], 0.98)
    z_flag = (df.z_n >= z_thr).to_numpy()
    from sklearn.neighbors import LocalOutlierFactor
    Xs = (X - X[train].mean(0)) / np.where(X[train].std(0) > 0, X[train].std(0), 1)
    lof = LocalOutlierFactor(n_neighbors=50, contamination=0.02, novelty=True).fit(Xs[train])
    s_lof = lof.decision_function(Xs)
    base = []
    for name, s, f in [("Isolation Forest + NDVI (ours)", score, flag),
                       ("Isolation Forest, no NDVI", s_nondvi, s_nondvi < 0),
                       ("Local Outlier Factor", s_lof, s_lof < 0),
                       ("z-score top 2% (rule)", -df.z_n.to_numpy(), z_flag)]:
        base.append(dict(method=name, test_flag_share=round(float(f[test].mean()), 4),
                         high_share=round(float((df.dev_log_n[f] >= 0).mean()), 3),
                         median_detections=float(df.n_detections[f].median()),
                         pa_share_mean=round(float(df.pa_share[f].mean()), 3),
                         overlap_with_ours=round(float((f & flag).sum() / f.sum()), 3)))
    RES["baselines_anomaly"] = base

    # Confusion matrices
    cm_rule = confusion_matrix(rule[test], flag[test], labels=[False, True])
    cm_ndvi = confusion_matrix(s_nondvi < 0, flag, labels=[False, True])
    RES["cm_rule"], RES["cm_ndvi"] = cm_rule.tolist(), cm_ndvi.tolist()
    # SHAP
    rng = np.random.default_rng(0)
    idx = np.concatenate([np.flatnonzero(flag), rng.choice(np.flatnonzero(~flag), 2000, replace=False)])
    sv = shap.TreeExplainer(forest).shap_values(X[idx])
    imp = pd.Series(np.abs(sv).mean(0), index=mda.FEATURES).sort_values()
    RES["flags_per_fire_year"] = df[flag].groupby((df.year_month // 100) - (df.year_month % 100 < 8)).size().to_dict()
    imp_flag = pd.Series(np.abs(sv[: flag.sum()]).mean(0), index=mda.FEATURES)
    RES["shap_mean_abs"] = imp.sort_values(ascending=False).round(4).to_dict()
    RES["shap_mean_abs_flagged"] = imp_flag.sort_values(ascending=False).round(4).to_dict()

    # Surrogate rules
    tree = DecisionTreeClassifier(max_depth=3, min_samples_leaf=50, random_state=0)
    tree.fit(df[mda.FEATURES], flag)
    RES["surrogate_fidelity"] = round(float((tree.predict(df[mda.FEATURES]) == flag).mean()), 4)
    leaf = tree.apply(df[mda.FEATURES])
    pred = tree.predict(df[mda.FEATURES])
    RES["surrogate_precision"] = round(float(flag[pred].mean()), 3) if pred.any() else None
    RES["surrogate_recall"] = round(float(pred[flag].mean()), 3)
    RES["surrogate_rules"] = export_text(tree, feature_names=mda.FEATURES, decimals=2)

    # Scalability and latency of task 2
    sizes = [10_000, 25_000, 50_000, 94_758]
    times = []
    for n in sizes:
        sub = rng.choice(np.flatnonzero(train), n, replace=False)
        _, t = timed(lambda: IsolationForest(n_estimators=200, random_state=0, n_jobs=-1).fit(X[sub]).decision_function(X))
        times.append(t)
    one_month = X[df.year_month == df.year_month.max()]
    _, t_month = timed(forest.decision_function, one_month)
    _, t_feat = timed(lambda: mda.add_features(df[["location_key", "year_month", "n_detections", "n_in_pa",
                                                    "frp_sum_mw", "frp_max_mw", "n_night"]].copy()))
    RES["if_scaling"] = dict(zip(map(str, sizes), [round(t, 2) for t in times]))
    RES["if_latency"] = dict(score_one_month_ms=round(1000 * t_month, 1), districts=len(one_month),
                             feature_build_s=round(t_feat, 2))
    return conv, sizes, times


# ---------------------------------------------------------------- task 1 baselines
def spatial_dbscan(x, y, eps_km, min_pts):
    """DBSCAN on the ground only (time ignored): the superseded approach."""
    xy = np.column_stack([x, y]) / (eps_km * 1000)
    pairs = cKDTree(xy).query_pairs(1.0, output_type="ndarray")
    n = len(x)
    deg = 1 + np.bincount(pairs[:, 0], minlength=n) + np.bincount(pairs[:, 1], minlength=n)
    core = deg >= min_pts
    cc = pairs[core[pairs[:, 0]] & core[pairs[:, 1]]]
    g = coo_matrix((np.ones(len(cc)), (cc[:, 0], cc[:, 1])), shape=(n, n))
    _, comp = connected_components(g, directed=False)
    label = np.where(core, comp, -1)
    for a, b in ((0, 1), (1, 0)):
        m = core[pairs[:, b]] & ~core[pairs[:, a]]
        label[pairs[m, a]] = comp[pairs[m, b]]
    return label


def grid_day(x, y, t_days, cell_km, min_pts):
    """Same-day 1.5 km grid cells; cells with fewer than min_pts detections are noise."""
    key = pd.Series(list(zip((x // (cell_km * 1000)).astype(int), (y // (cell_km * 1000)).astype(int),
                             np.floor(t_days).astype(int))))
    codes, _ = pd.factorize(key)
    size = np.bincount(codes)
    return np.where(size[codes] >= min_pts, codes, -1)


def describe(df, label, pts, rng):
    d = df.assign(lab=label)
    m = d[d.lab >= 0]
    g = m.groupby("lab")
    ext = np.hypot(g.x.max() - g.x.min(), g.y.max() - g.y.min()) / 1000
    dur = (g.epoch.max() - g.epoch.min()) / 86400
    multi = (g.satellite_code.nunique() > 1).mean()
    _, sil, _ = mfe.silhouette(pts, label, rng)
    return dict(events=int(g.ngroups), noise_pct=round(100 * float((label < 0).mean()), 1),
                max_extent_km=round(float(ext.max()), 1), max_days=round(float(dur.max()), 1),
                multi_satellite_pct=round(100 * float(multi), 1), silhouette=round(float(sil.mean()), 3))


def event_experiments(cur):
    df = mfe.read_year(cur, SWEEP_YEAR)
    x, y, t = df.x.to_numpy(), df.y.to_numpy(), df.epoch.to_numpy() / 86400
    RES["sweep_year_detections"] = len(df)

    # parameter sweep (noise % and events vs eps)
    sweep = []
    for ed in (1.0, 2.0, 5.0):
        for ek in (0.75, 1.0, 1.5, 2.0):
            lab, _, _ = mfe.st_dbscan(x, y, t, ek, ed, 3)
            sweep.append(dict(eps_km=ek, eps_days=ed, events=int(len(np.unique(lab[lab >= 0]))),
                              noise_pct=round(100 * float((lab < 0).mean()), 1)))
    RES["sweep"] = sweep

    # baselines, all scored in the same space-time units
    rng = np.random.default_rng(mfe.SEED)
    pts = np.column_stack([x / 1500, y / 1500, t / 2])
    lab, _, _ = mfe.st_dbscan(x, y, t, 1.5, 2.0, 3)
    base = [dict(method="ST-DBSCAN (ours)", **describe(df, lab, pts, rng))]
    base.append(dict(method="Same-day 1.5 km grid", **describe(df, grid_day(x, y, t, 1.5, 3), pts, rng)))
    base.append(dict(method="Spatial DBSCAN (no time)", **describe(df, spatial_dbscan(x, y, 1.5, 3), pts, rng)))
    base.append(dict(method="No clustering", events=len(df), noise_pct=0.0, max_extent_km=0.0, max_days=0.0,
                     multi_satellite_pct=0.0, silhouette=None))
    RES["baselines_events"] = base

    # scalability vs data volume
    sc = []
    for frac in (0.1, 0.25, 0.5, 0.75, 1.0):
        sel = np.sort(rng.choice(len(df), int(frac * len(df)), replace=False))
        _, ts = timed(mfe.st_dbscan, x[sel], y[sel], t[sel], 1.5, 2.0, 3)
        _, tb = timed(spatial_dbscan, x[sel], y[sel], 1.5, 3)
        sc.append(dict(n=len(sel), st_dbscan_s=round(ts, 2), spatial_dbscan_s=round(tb, 2)))
    RES["dbscan_scaling"] = sc
    return sweep, sc


# ---------------------------------------------------------------- map + latency
def fig_map(cur):
    cur.execute("SELECT longitude::float8, latitude::float8, n_detections, n_in_protected_area > 0 FROM dds.ml_fire_event")
    ev = pd.DataFrame(cur.fetchall(), columns=["lon", "lat", "n", "pa"])
    cur.execute("""SELECT count(*), count(*) FILTER (WHERE n_in_protected_area > 0),
                          percentile_cont(0.5) WITHIN GROUP (ORDER BY n_detections), max(n_detections),
                          avg(duration_days)::float8, count(*) FILTER (WHERE n_satellites > 1)
                     FROM dds.ml_fire_event""")
    n, pa, med, mx, dur, multi = cur.fetchone()
    RES["events_total"] = dict(events=n, in_pa=pa, median_size=med, max_size=mx,
                               mean_days=round(dur, 2), multi_satellite=multi)
    fig, ax = plt.subplots(figsize=(W1, 3.2))
    small = ev[ev.n < 50]
    big = ev[ev.n >= 50]
    ax.scatter(small.lon, small.lat, s=0.05, c="0.75", rasterized=True, label="event, < 50 detections")
    ax.scatter(big.lon[~big.pa], big.lat[~big.pa], s=big.n[~big.pa] / 150, c="0.35", alpha=0.6,
               label=">= 50, outside protected areas", rasterized=True)
    ax.scatter(big.lon[big.pa], big.lat[big.pa], s=big.n[big.pa] / 150, c="tab:red", alpha=0.6,
               label=">= 50, touching a protected area", rasterized=True)
    ax.set_aspect("equal")
    ax.set_xlabel("longitude")
    ax.set_ylabel("latitude")
    ax.legend(fontsize=6, loc="lower left", markerscale=3, frameon=False)
    save(fig, "event_map")


def fig_latency(cur):
    cur.execute("""SELECT event_type, execution_timestamp FROM meta.event_log
                    WHERE log_key BETWEEN 375 AND 386 ORDER BY log_key""")
    rows = cur.fetchall()
    cur.execute("SELECT note FROM meta.event_log WHERE log_key = 386")
    last = json.loads(cur.fetchone()[0])["seconds"]
    names = {"STAGE_LOAD_FIRMS": "load_stage", "STAGE_CLEAN_DEDUP": "clean_stage",
             "LOAD_REFERENCE_GADM": "load_reference", "STAGE_LOCATE_GADM": "locate_stage",
             "LOAD_WDPA_SCD2": "load_wdpa", "STAGE_LOCATE_PA": "locate_protected_area", "LOAD_DDS": "load_dds",
             "STAGE_LOAD_NDVI": "load_ndvi", "STAGE_NDVI_IMPUTE": "impute_ndvi",
             "LOAD_NDVI_DISTRICT_MONTH": "load_ndvi_dds", "MINE_FIRE_EVENTS": "mine_fire_events",
             "MINE_DISTRICT_ANOMALIES": "mine_district_anomalies"}
    secs = [(rows[i + 1][1] - rows[i][1]).total_seconds() for i in range(len(rows) - 1)] + [last]
    lat = pd.Series(secs, index=[names[r[0]] for r in rows])
    RES["latency_s"] = lat.round(0).to_dict()
    cur.execute("SELECT note FROM meta.event_log WHERE log_key = 385")
    RES["per_fire_year"] = json.loads(cur.fetchone()[0])["per_fire_year"]


def fig_schema():
    fig, ax = plt.subplots(figsize=(W1, 2.6))
    ax.axis("off")
    box = dict(boxstyle="square,pad=0.35", fc="white", ec="black", lw=0.7)
    ax.text(0.5, 0.5, "fact_active_fire\n13.6 M rows\none row per detection\nFRP, brightness, position",
            ha="center", va="center", fontsize=7, bbox=dict(box, lw=1.4))
    dims = [("dim_date\n6,940", 0.12, 0.88), ("dim_time\n1,440 minutes", 0.5, 0.92),
            ("dim_location\n938 districts", 0.88, 0.88), ("dim_satellite_\ninstrument (11)", 0.1, 0.12),
            ("dim_detection_flag\n24 (junk)", 0.5, 0.06), ("dim_protected_area\n491 versions (SCD2)", 0.88, 0.12)]
    for text, x, y in dims:
        ax.annotate("", xy=(0.5, 0.5), xytext=(x, y), arrowprops=dict(arrowstyle="-", lw=0.6, shrinkA=14, shrinkB=30))
        ax.text(x, y, text, ha="center", va="center", fontsize=6.5, bbox=box)
    ax.text(0.88, 0.45, "bridge_fire_\nprotected_area\n1.36 M", ha="center", va="center", fontsize=6.5,
            bbox=dict(box, ls="--"))
    ax.set_xlim(-0.05, 1.05)
    ax.set_ylim(-0.05, 1.02)
    save(fig, "schema")


def plot_results():
    """Every chart that needs only results.json."""
    lat = pd.Series(RES["latency_s"])
    fig, ax = plt.subplots(figsize=(W1, 2.4))
    colors = ["tab:red" if n.startswith("mine") else "0.5" for n in lat.index]
    ax.barh(lat.index[::-1], lat.values[::-1] / 60, color=colors[::-1])
    ax.set_xlabel("minutes (nightly run, 2 Dec 2026)")
    save(fig, "latency")

    fig, axs = plt.subplots(1, 2, figsize=(W1, 1.9))
    for ax, cm, title, ylab in [(axs[0], np.array(RES["cm_rule"]), "(a) test months", "z-rule"),
                                (axs[1], np.array(RES["cm_ndvi"]), "(b) all months", "model without NDVI")]:
        ax.imshow(np.log1p(cm), cmap="Greys", vmax=np.log1p(cm).max() * 1.6)
        for (i, j), v in np.ndenumerate(cm):
            ax.text(j, i, f"{v:,}", ha="center", va="center", fontsize=7)
        ax.set_xticks([0, 1], ["normal", "anom."], fontsize=6.5)
        ax.set_yticks([0, 1], ["normal", "anom."], fontsize=6.5)
        ax.set_xlabel("Isolation Forest", fontsize=7)
        ax.set_ylabel(ylab, fontsize=7)
        ax.set_title(title, fontsize=8)
    save(fig, "confusion")

    imp = pd.Series(RES["shap_mean_abs"]).sort_values()
    fig, ax = plt.subplots(figsize=(W1, 2.6))
    ax.barh(imp.index, imp.values, color="0.4")
    ax.tick_params(axis="y", labelsize=6.5)
    ax.set_xlabel("mean |SHAP value|")
    save(fig, "shap")

    fig, axs = plt.subplots(1, 2, figsize=(W1 * 2, 1.9))
    conv = pd.DataFrame(RES["convergence"])
    axs[0].plot(conv.n, conv.rho, "o-", c="0.2", label="rank agreement with 1,000-tree forest")
    axs[0].plot(conv.n, conv.auc, "s--", c="tab:red", label="ROC-AUC vs. z-rule (test)")
    axs[0].set_xscale("log")
    axs[0].set_xlabel("number of trees")
    axs[0].set_ylabel("score")
    axs[0].set_title("(a) Isolation Forest convergence", fontsize=8)
    axs[0].legend(fontsize=6, frameon=False)
    sw = pd.DataFrame(RES["sweep"])
    for ed, g in sw.groupby("eps_days"):
        axs[1].plot(g.eps_km, g.noise_pct, "o-", label=f"time radius {ed:g} d")
    axs[1].set_xlabel("ground radius (km)")
    axs[1].set_ylabel("noise (% of detections)")
    axs[1].set_title(f"(b) ST-DBSCAN sweep, fire year {SWEEP_YEAR}/{SWEEP_YEAR % 100 + 1}", fontsize=8)
    axs[1].legend(fontsize=6, frameon=False)
    save(fig, "curves")

    fig, axs = plt.subplots(1, 2, figsize=(W1 * 2, 1.9))
    s = pd.DataFrame(RES["dbscan_scaling"])
    axs[0].plot(s.n / 1000, s.st_dbscan_s, "o-", c="tab:red", label="ST-DBSCAN (ours)")
    axs[0].plot(s.n / 1000, s.spatial_dbscan_s, "s--", c="0.4", label="spatial-only DBSCAN")
    axs[0].set_xlabel("detections (thousands)")
    axs[0].set_ylabel("seconds")
    axs[0].set_title("(a) clustering one fire year", fontsize=8)
    axs[0].legend(fontsize=6, frameon=False)
    sz = pd.Series(RES["if_scaling"])
    axs[1].plot(sz.index.astype(int) / 1000, sz.values, "o-", c="tab:red")
    axs[1].set_ylim(0, sz.max() * 1.3)
    axs[1].set_xlabel("training district-months (thousands)")
    axs[1].set_ylabel("seconds (fit + score 142k)")
    axs[1].set_title("(b) Isolation Forest", fontsize=8)
    save(fig, "scalability")

    py = pd.DataFrame(RES["per_fire_year"]).T
    py.index = py.index.astype(int)
    py = py[(py.index > 2011) & (py.index < 2026 + 0)]
    flags = pd.Series(RES["flags_per_fire_year"]).rename(int)
    fig, axs = plt.subplots(1, 3, figsize=(W1 * 2, 1.8))
    labels = [f"{y % 100:02d}/{(y + 1) % 100:02d}" for y in py.index]
    axs[0].bar(labels, py.events / 1000, color="0.5")
    axs[0].set_title("(a) fire events (thousands)", fontsize=8)
    axs[1].plot(labels, py.silhouette, "o-", c="0.2")
    axs[1].set_title("(b) silhouette", fontsize=8)
    fl = flags.reindex(py.index)
    axs[2].bar(labels, fl.values, color="tab:red")
    axs[2].set_title("(c) anomalous district-months", fontsize=8)
    for ax in axs:
        ax.tick_params(axis="x", labelrotation=90, labelsize=6)
    save(fig, "per_year")


def main():
    global RES
    conn = psycopg2.connect(**mda.DB)
    conn.set_session(readonly=True)
    cur = conn.cursor()
    fig_architecture()
    fig_schema()
    fig_map(cur)
    if "--plots-only" in sys.argv:
        RES = json.loads((ROOT / "report" / "results.json").read_text())
        fig_latency(cur)
    else:
        fig_latency(cur)
        event_experiments(cur)
        anomaly_experiments(cur)
        (ROOT / "report" / "results.json").write_text(json.dumps(RES, indent=2, default=str))
    plot_results()


if __name__ == "__main__":
    main()
