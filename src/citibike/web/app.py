"""Streamlit dashboard: Citi Bike Jersey City — Trip Flow Forecasting and Real Time Station Monitoring.

Three views: Pantau sekarang (live GBFS state + next-hour forecast + priority list),
Pola perjalanan (top internal-JC OD, weekly heatmap, NMF station-pair patterns, boundary cohorts),
Akurasi model (walk-forward / test metrics, actual vs predicted, ablations). All data from PostgreSQL serving
tables (read-only role); freshness is recomputed from the wall clock on every render."""
from __future__ import annotations

import json
import warnings

warnings.filterwarnings("ignore", category=DeprecationWarning, module="plotly")
import os
from datetime import datetime, timezone

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from citibike.web import queries as Q

MODE = os.environ.get("CITIBIKE_MODE", "jc_smoke")
SCHEMA = f"citibike_{MODE}"
TZ = "America/New_York"
FRESH_S = int(os.environ.get("FRESHNESS_SECONDS", "300"))
REFRESH_S = int(os.environ.get("REFRESH_SECONDS", "60"))
LOW = 3                                   # "hampir kosong/penuh" threshold (bikes or docks)
DOW = {1: "Min", 2: "Sen", 3: "Sel", 4: "Rab", 5: "Kam", 6: "Jum", 7: "Sab"}
MODEL_COLORS = {"actual": "#222222", "baseline": "#9e9e9e", "rf_base_c0": "#1f77b4", "rf_nmf4_c0": "#6baed6",
                "gbt_base_c0": "#d62728", "gbt_nmf4_c0": "#ff9896",
                # f3 walk-forward candidates
                "f1_reference_baseline": "#9e9e9e", "seasonal_naive_lag": "#bcbd22", "gbt_f2recipe": "#d62728",
                "gbt_f2recipe_net": "#ff7f0e", "gbt_f3core": "#1f77b4", "gbt_f3wx": "#9467bd", "gbt_f3wxhol": "#2ca02c",
                # ADR-019 benchmarks
                "glm_poisson_f2recipe": "#8c564b", "sarimax_s24_8w": "#17becf"}
MODEL_LABELS = {"f1_reference_baseline": "Baseline profil historis", "seasonal_naive_lag": "Naif musiman (rata-rata 3 bulan)",
                "gbt_f2recipe": "GBT + cuaca (resep f2)", "gbt_f2recipe_net": "GBT + cuaca + jaringan (f3b)",
                "gbt_f3core": "GBT inti f3", "gbt_f3wx": "GBT f3 + cuaca", "gbt_f3wxhol": "GBT f3 + cuaca + libur",
                "glm_poisson_f2recipe": "Poisson GLM (pembanding)", "sarimax_s24_8w": "SARIMAX per stasiun (pembanding)",
                "baseline": "Baseline profil historis"}
# Station status: one meaning per color, validated with the dataviz palette checker (light mode; WARN on contrast is
# relieved by the legend, hover text and the table). Gray = no usable data, deliberately neutral.
STATUS_ORDER = ["Kosong", "Hampir kosong", "Normal", "Hampir penuh", "Penuh", "Tidak aktif / data lama"]
STATUS_COLORS = {"Kosong": "#c92a2a", "Hampir kosong": "#f08c00", "Normal": "#12b886",
                 "Hampir penuh": "#4dabf7", "Penuh": "#5f3dc4", "Tidak aktif / data lama": "#868e96"}
STATUS_HELP = {"Kosong": "0 sepeda: tidak bisa meminjam", "Hampir kosong": f"1–{LOW} sepeda tersisa",
               "Normal": "sepeda dan dock cukup", "Hampir penuh": f"1–{LOW} dock tersisa",
               "Penuh": "0 dock: tidak bisa mengembalikan", "Tidak aktif / data lama": "stasiun tidak melayani atau datanya tidak segar"}

st.set_page_config(page_title="Citi Bike Jersey City", page_icon="🚲", layout="wide", initial_sidebar_state="expanded")
st.markdown("""<style>
.block-container {padding-top: 1.4rem; padding-bottom: 2rem; max-width: 1440px;}
div[data-testid="stMetric"] {background: rgba(128,128,128,0.08); border-radius: 10px; padding: 10px 14px;}
div[data-testid="stMetricLabel"] p {font-size: 0.85rem;}
h3 {margin-top: 0.4rem;}
</style>""", unsafe_allow_html=True)


def lbl(name: str) -> str:
    return MODEL_LABELS.get(name, name)


def model_color(name: str):
    if name in MODEL_COLORS:
        return MODEL_COLORS[name]
    ext = ("_wx" in name) or ("_hol" in name)        # f2 weather/holiday candidates
    if name.startswith("rf_"):
        return "#2ca02c" if ext and "wxhol" in name else "#98df8a" if ext else "#6baed6" if "nmf" in name else "#1f77b4"
    if name.startswith("gbt_"):
        return "#9467bd" if ext and "wxhol" in name else "#c5b0d5" if ext else "#ff9896" if "nmf" in name else "#d62728"
    return "#9e9e9e"


@st.cache_data(ttl=600, show_spinner=False)
def cached(name, *args):
    return getattr(Q, name)(SCHEMA, *args)


@st.cache_data(ttl=20, show_spinner=False)
def live(name, *args):
    return getattr(Q, name)(SCHEMA, *args)


def local(ts, fmt="%Y-%m-%d %H:%M %Z"):
    if ts is None or (isinstance(ts, float) and np.isnan(ts)) or pd.isna(ts):
        return "—"
    return pd.Timestamp(ts).tz_convert(TZ).strftime(fmt)


def age_s(ts, now):
    return None if ts is None or pd.isna(ts) else (now - pd.Timestamp(ts).to_pydatetime()).total_seconds()


def status_text(last, now_):
    a = age_s(last, now_)
    if last is None or pd.isna(last):
        return ":red[● OFFLINE] — belum ada observasi live"
    if a <= FRESH_S:
        return f":green[● LIVE] — data {int(a)} detik lalu"
    return f":orange[● DATA LAMA] — data {int(a // 60)} menit lalu (batas {FRESH_S // 60} menit)"


# ------------------------------------------------------------------ data needed by the header / sidebar
now = datetime.now(timezone.utc)
try:
    am = cached("active_model")
    exp = cached("export_info")
except Q.DBUnavailable as e:
    st.title("🚲 Citi Bike Jersey City")
    st.error(f"Database serving tidak dapat dihubungi ({e}). Data tidak ditampilkan agar tidak menyesatkan; "
             "coba lagi setelah layanan PostgreSQL pulih.")
    st.stop()

reg = json.loads(am.iloc[0]["registry"]) if len(am) and isinstance(am.iloc[0]["registry"], str) else (am.iloc[0]["registry"] if len(am) else {})
VARIANT = Q.VARIANT
EVAL_SPLIT = "walkforward" if VARIANT == "f3" else "test"            # split shown in the model tab
BASELINE = "f1_reference_baseline" if VARIANT == "f3" else "baseline"

# ------------------------------------------------------------------ sidebar: how to use, map style, about
with st.sidebar:
    st.markdown("### Cara pakai")
    st.markdown("1. **Pantau sekarang**: lihat warna stasiun di peta. Merah/oranye = sepeda hampir habis, "
                "biru/ungu = dock hampir penuh.\n"
                "2. Pilih stasiun di panel kanan peta untuk melihat detail dan prediksi satu jam ke depan.\n"
                "3. **Pola perjalanan**: rute populer dan jam sibuk dari data historis.\n"
                "4. **Akurasi model**: seberapa jauh prediksi meleset dari kenyataan.")
    with st.expander("Untuk siapa dashboard ini?"):
        st.markdown("- **Petugas penyeimbangan**: stasiun mana yang perlu diisi atau dikosongkan.\n"
                    "- **Pengguna sepeda**: apakah stasiun tujuan masih punya sepeda atau dock.\n"
                    "- **Analis / dosen**: pola perjalanan dan batas akurasi model.\n\n"
                    "Persona ini perkiraan untuk merancang dashboard, bukan hasil survei.")
    st.divider()
    # Carto GL style memakai API key dari env CARTO_API_KEY (disimpan di infra/.env di server, tidak di repo).
    # Tanpa key, pilihan Carto tidak ditampilkan karena tile-nya diberi watermark "API KEY REQUIRED".
    CARTO_KEY = os.environ.get("CARTO_API_KEY", "").strip()
    BASEMAPS = {"OpenStreetMap": "open-street-map"}
    if CARTO_KEY:
        BASEMAPS["Carto terang"] = f"https://basemaps.cartocdn.com/gl/positron-gl-style/style.json?key={CARTO_KEY}"
        BASEMAPS["Carto gelap"] = f"https://basemaps.cartocdn.com/gl/dark-matter-gl-style/style.json?key={CARTO_KEY}"
    basemap = BASEMAPS[st.radio("Gaya peta", list(BASEMAPS), index=1 if CARTO_KEY else 0, key="basemap",
                                help="Berlaku untuk semua peta di dashboard.")]
    st.divider()
    with st.expander("Tentang model & data"):
        ref_iv = reg.get("reference_interval_local") or ["—"]
        st.markdown(f"- **Cakupan:** Jersey City saja · mode `{MODE}`\n"
                    f"- **Model aktif:** `{reg.get('model_version', '—')}`\n"
                    f"- **Data latih:** {ref_iv[0]} … {reg.get('fitting_cutoff_local', '—')} (cutoff, eksklusif)\n"
                    f"- **Dataset:** `{exp.iloc[0]['dataset_version'] if len(exp) else '—'}`\n"
                    f"- **Label:** `{reg.get('metric_label', '—')}` · `{reg.get('live_label', '—')}`")
        if VARIANT == "f3":
            st.markdown("Model dipilih dengan **walk-forward bulanan** (12 fold, Okt 2025 – Sep 2026, expanding window), "
                        "lalu di-fit ulang pada semua bulan s/d Sep 2026. Fitur: pola stasiun + cuaca per jam (prakiraan "
                        "Open-Meteo saat forecast dibuat). Fold Apr–Sep 2026 berlabel post-hoc (bulan test f1).")
        elif VARIANT == "f2":
            st.markdown("Varian f2: fitur tambahan cuaca per jam dan hari libur federal AS. Metrik test berlabel POST_HOC.")
    st.caption("Sumber: GBFS Citi Bike (live), arsip perjalanan JC- (historis), cuaca Open-Meteo.com (CC BY 4.0). "
               "Peta dasar © OpenStreetMap contributors (ODbL); gaya Carto © CARTO.")

# ------------------------------------------------------------------ header
h1, h2 = st.columns([3, 1.4], vertical_alignment="bottom")
with h1:
    st.title("🚲 Citi Bike Jersey City")
    st.caption("Ketersediaan sepeda dan dock secara langsung, plus prediksi perjalanan satu jam ke depan per stasiun.")


@st.fragment(run_every=REFRESH_S)
def live_badge():
    now_ = datetime.now(timezone.utc)
    try:
        c = live("collector_last")
    except Q.DBUnavailable:
        st.markdown(":red[● database tidak dapat dihubungi]")
        return
    last_obs = c.iloc[0]["last_obs"] if len(c) else None
    st.markdown(f"**{status_text(last_obs, now_)}**")
    if last_obs is not None and pd.notna(last_obs):
        st.caption(f"Observasi PostgreSQL terbaru: {pd.Timestamp(last_obs).tz_convert('UTC').isoformat()}")
    st.caption(f"Diperbarui otomatis tiap {REFRESH_S} detik")


with h2:
    live_badge()
if reg.get("live_label") == "MODEL_DEMO_ONLY":
    st.warning("Mode smoke: model dilatih dari Januari 2025 (3 minggu) dan dipakai pada data live 2026 hanya untuk demo "
               "integrasi pipeline. Ranking/forecast BUKAN saran operasional tervalidasi.")

tab1, tab2, tab3 = st.tabs(["📍 Pantau sekarang", "🗺️ Pola perjalanan", "📈 Akurasi model"])


# ------------------------------------------------------------------ TAB 1
def station_status(lt: pd.DataFrame) -> pd.Series:
    bikes = lt["num_bikes_available"].fillna(0)
    docks = lt["num_docks_available"].fillna(0)
    serving = lt["is_installed"].fillna(False) & (lt["is_renting"].fillna(False) | lt["is_returning"].fillna(False))
    conds = [~lt["fresh"] | ~serving, bikes == 0, docks == 0, bikes <= LOW, docks <= LOW]
    return pd.Series(np.select(conds, ["Tidak aktif / data lama", "Kosong", "Penuh", "Hampir kosong", "Hampir penuh"],
                               default="Normal"), index=lt.index)


def capacity_bar(b, eb, d, bo, do_, cap):
    """One stacked bar that shows what the capacity is made of (answers 'kenapa angkanya tidak pas')."""
    classic = max(b - eb, 0)
    parts = [("Sepeda biasa", classic, "#1c7ed6"), ("E-bike", eb, "#7048e8"), ("Dock kosong", d, "#adb5bd"),
             ("Rusak / nonaktif", bo + do_, "#f08c00")]
    tot = b + d + bo + do_
    if cap is not None and cap > tot:
        parts.append(("Tidak dilaporkan feed", cap - tot, "rgba(134,142,150,0.25)"))
    fig = go.Figure()
    for name, v, c in parts:
        if v > 0:
            fig.add_trace(go.Bar(y=[""], x=[v], name=f"{name} ({v})", orientation="h", marker=dict(color=c),
                                 hovertemplate=f"{name}: {v}<extra></extra>"))
    if cap is not None:
        fig.add_vline(x=cap, line=dict(color="#c92a2a" if tot > cap else "#495057", width=2, dash="dot"),
                      annotation_text=f"kapasitas {cap}", annotation_position="top")
    fig.update_layout(barmode="stack", height=150, margin=dict(l=0, r=0, t=28, b=0), bargap=0.35,
                      legend=dict(orientation="h", y=-0.35, x=0, font=dict(size=11)), xaxis=dict(showgrid=False),
                      yaxis=dict(showticklabels=False))
    return fig


@st.fragment(run_every=REFRESH_S)
def overview_live():
    """Re-runs every REFRESH_S seconds on its own (only this part of the page), so the map, KPIs, forecast and
    windows follow the stream without a manual reload. Freshness is recomputed from the wall clock each run."""
    now = datetime.now(timezone.utc)
    try:
        c = live("collector_last")
        lt = live("latest")
        fr = live("next_forecast_run")
        wn = live("windows_recent", 3)
    except Q.DBUnavailable as e:
        st.error(f"Database tidak dapat dihubungi: {e}")
        return
    last_obs = c.iloc[0]["last_obs"] if len(c) else None
    obs_age = age_s(last_obs, now)
    if lt.empty:
        st.info("Belum ada status stasiun live. Pastikan collector dan streaming berjalan.")
        return
    lt = lt.copy()
    lt["source_age_s"] = [age_s(t, now) for t in lt["source_last_reported_utc"]]
    lt["fresh"] = (lt["source_age_s"].fillna(1e12) <= FRESH_S) & (obs_age is not None and obs_age <= FRESH_S)
    lt["mapped"] = lt["canonical_station_id"].notna()
    lt["status"] = station_status(lt)
    has_fc = lt["predicted_departures"].notna()
    counts = lt["status"].value_counts().reindex(STATUS_ORDER, fill_value=0)
    attention = int(counts[["Kosong", "Hampir kosong", "Hampir penuh", "Penuh"]].sum())

    # ---- forecast window label
    fc_label = None
    if len(fr):
        f0 = fr.iloc[0]
        t0 = pd.Timestamp(f0["target_start_utc"])
        fc_label = f"{local(t0, '%H:%M')}–{local(t0 + pd.Timedelta(hours=1), '%H:%M')}"
        fc_running = t0.to_pydatetime() <= now

    # ---- KPI row
    k = st.columns(5)
    active_stations = lt[lt["status"] != "Tidak aktif / data lama"]
    active = len(active_stations)
    k[0].metric("Stasiun aktif", f"{active} / {len(lt)}", help="stasiun JC di feed live yang sedang melayani dan datanya segar")
    k[1].metric("Sepeda tersedia", int(active_stations["num_bikes_available"].sum()) if active else "—",
                help=f"stasiun aktif, termasuk {int(active_stations['num_ebikes_available'].sum())} e-bike")
    k[2].metric("Dock kosong", int(active_stations["num_docks_available"].sum()) if active else "—",
                help="slot untuk mengembalikan sepeda di stasiun aktif")
    k[3].metric("Kosong atau penuh", int(counts["Kosong"] + counts["Penuh"]) if active else "—",
                help=f"kosong {counts['Kosong']}, penuh {counts['Penuh']}. Ditambah hampir kosong {counts['Hampir kosong']} "
                     f"dan hampir penuh {counts['Hampir penuh']}, total {attention} stasiun perlu perhatian (filter peta).")
    if fc_label and has_fc.any():
        k[4].metric(f"Prediksi berangkat {fc_label}", f"≈ {lt['predicted_departures'].sum():.0f}",
                    help=f"jumlah prediksi keberangkatan dari {int(has_fc.sum())} stasiun yang punya forecast")
    else:
        k[4].metric("Prediksi jam berikut", "—", help="forecast belum terbit atau kedaluwarsa (scheduler tiap jam)")

    # ---- one-sentence summary in plain language
    parts = []
    if counts["Kosong"]:
        parts.append(f"**{counts['Kosong']} stasiun kosong**")
    if counts["Penuh"]:
        parts.append(f"**{counts['Penuh']} stasiun penuh**")
    near = counts["Hampir kosong"] + counts["Hampir penuh"]
    if near:
        parts.append(f"{near} hampir kosong/penuh")
    if not active:
        summary = "Belum ada stasiun dengan status segar yang sedang melayani."
    elif parts:
        summary = "Saat ini " + ", ".join(parts) + "."
    else:
        summary = "Saat ini semua stasiun aktif punya sepeda dan dock yang cukup."
    if fc_label:
        summary += (f" Prediksi untuk jam {fc_label} " + ("(sedang berjalan)" if fc_running else "(jam berikutnya)")
                    + f" dibuat {local(fr.iloc[0]['generated_at_utc'], '%H:%M')}.")
    st.markdown(summary)

    # ---- map (left) + station panel (right)
    left, right = st.columns([2.3, 1], gap="medium")
    with left:
        view = st.radio("Tampilkan", ["Semua", "Perlu perhatian", "Kosong & hampir kosong", "Penuh & hampir penuh"],
                        horizontal=True, key="filter_status", label_visibility="collapsed")
        m = lt.dropna(subset=["lat", "lon"]).copy()
        m["bikes"] = m["num_bikes_available"].fillna(0).astype(int)
        m["docks"] = m["num_docks_available"].fillna(0).astype(int)
        m["ebikes"] = m["num_ebikes_available"].fillna(0).astype(int)
        m["rusak"] = (m["num_bikes_disabled"].fillna(0) + m["num_docks_disabled"].fillna(0)).astype(int)
        m["kapasitas"] = m["capacity"].fillna(0).astype(int)
        m["prediksi"] = np.where(m["predicted_departures"].notna(),
                                 "↑ " + m["predicted_departures"].round(1).astype(str) + " berangkat · ↓ "
                                 + m["predicted_arrivals"].round(1).astype(str) + " tiba",
                                 np.where(m["mapped"], "tidak tersedia", "stasiun baru: model belum mengenalinya"))
        keep = {"Semua": STATUS_ORDER, "Perlu perhatian": ["Kosong", "Hampir kosong", "Hampir penuh", "Penuh"],
                "Kosong & hampir kosong": ["Kosong", "Hampir kosong"], "Penuh & hampir penuh": ["Hampir penuh", "Penuh"]}[view]
        m = m[m["status"].isin(keep)]
        if m.empty:   # keep the map (and the other basemap context) even when the filter matches nothing
            st.info(f"Tidak ada stasiun dengan status '{view}' saat ini.")
            m = lt.dropna(subset=["lat", "lon"]).head(0).assign(bikes=0, docks=0, ebikes=0, rusak=0, kapasitas=0, prediksi="")
        fig = px.scatter_mapbox(m, lat="lat", lon="lon", color="status", size=m["kapasitas"].clip(lower=6),
                                size_max=18, color_discrete_map=STATUS_COLORS, category_orders={"status": STATUS_ORDER},
                                zoom=12.3, height=560, mapbox_style=basemap, hover_name="station_name",
                                hover_data={"status": True, "bikes": True, "ebikes": True, "docks": True, "rusak": True,
                                            "kapasitas": True, "prediksi": True, "lat": False, "lon": False},
                                labels={"status": "Status", "bikes": "Sepeda", "ebikes": "  di antaranya e-bike",
                                        "docks": "Dock kosong", "rusak": "Rusak/nonaktif", "kapasitas": "Kapasitas",
                                        "prediksi": "Prediksi jam berikut"})
        pick_now = st.session_state.get("pick_station", "")
        sel_row = lt[lt["station_name"] == pick_now].head(1)
        if len(sel_row) and pd.notna(sel_row.iloc[0]["lat"]):
            fig.add_trace(go.Scattermapbox(lat=[sel_row.iloc[0]["lat"]], lon=[sel_row.iloc[0]["lon"]], mode="markers",
                                           marker=dict(size=30, color="#111111", opacity=0.3), hoverinfo="skip",
                                           showlegend=False))
            fig.update_layout(mapbox_center=dict(lat=float(sel_row.iloc[0]["lat"]), lon=float(sel_row.iloc[0]["lon"])))
        fig.update_layout(margin=dict(l=0, r=0, t=0, b=0),
                          legend=dict(title="", orientation="h", y=1.0, x=0, yanchor="bottom",
                                      bgcolor="rgba(255,255,255,0.75)", font=dict(color="#212529")))
        st.plotly_chart(fig, use_container_width=True)
        st.caption("Warna = status stasiun, ukuran titik = kapasitas. Arahkan kursor ke titik untuk angka lengkap.")

    with right:
        names_sorted = sorted(lt["station_name"].dropna().unique())
        pick = st.selectbox("🔎 Cari stasiun", [""] + list(names_sorted), key="pick_station",
                            format_func=lambda s: "Ketik nama stasiun…" if s == "" else s)
        if pick:
            r = lt[lt["station_name"] == pick].iloc[0]

            def _i(v):
                return int(v) if pd.notna(v) else 0
            cap = None if pd.isna(r["capacity"]) else int(r["capacity"])
            b, d, eb = _i(r["num_bikes_available"]), _i(r["num_docks_available"]), _i(r["num_ebikes_available"])
            bo, do_ = _i(r["num_bikes_disabled"]), _i(r["num_docks_disabled"])
            with st.container(border=True):
                stt = r["status"]
                st.markdown(f"#### {pick}\n<span style='background:{STATUS_COLORS[stt]};color:white;padding:2px 10px;"
                            f"border-radius:10px;font-size:0.85rem'>{stt}</span> "
                            f"<span style='font-size:0.85rem;opacity:0.75'>{STATUS_HELP[stt]}</span>", unsafe_allow_html=True)
                c1, c2 = st.columns(2)
                c1.metric("Sepeda", b, help=f"termasuk {eb} e-bike")
                c2.metric("Dock kosong", d)
                if pd.notna(r["predicted_departures"]) and pd.notna(r["predicted_arrivals"]):
                    c1.metric(f"Prediksi berangkat {fc_label or ''}", f"{r['predicted_departures']:.1f}")
                    c2.metric(f"Prediksi tiba {fc_label or ''}", f"{r['predicted_arrivals']:.1f}")
                else:
                    st.caption("Prediksi tidak tersedia untuk stasiun ini"
                               + ("." if r["mapped"] else " (stasiun baru, belum ada di data latih)."))
                st.plotly_chart(capacity_bar(b, eb, d, bo, do_, cap), use_container_width=True,
                                config={"displayModeBar": False})
                if cap is not None:
                    tot = b + d + bo + do_
                    if tot > cap:
                        st.warning(f"Angka dari feed melebihi kapasitas: {b} sepeda + {d} dock + {bo + do_} rusak = {tot}, "
                                   f"padahal kapasitas {cap}. Ini angka asli dari operator (GBFS), bukan hasil olahan kami.",
                                   icon="⚠️")
                    elif tot < cap:
                        st.caption(f"{cap - tot} slot tidak dilaporkan oleh feed (penyebabnya tidak diketahui dari data).")
                st.caption(f"Data stasiun: {local(r['source_last_reported_utc'], '%H:%M:%S %Z')}")
        else:
            st.markdown("**Ringkasan status**")
            sc = counts.reset_index()
            sc.columns = ["status", "n"]
            fs = go.Figure(go.Bar(x=sc["n"], y=sc["status"], orientation="h", text=sc["n"], textposition="outside",
                                  marker=dict(color=[STATUS_COLORS[s] for s in sc["status"]]),
                                  hovertemplate="%{y}: %{x} stasiun<extra></extra>"))
            fs.update_layout(height=260, margin=dict(l=0, r=30, t=0, b=0), xaxis=dict(visible=False),
                             yaxis=dict(autorange="reversed"), showlegend=False)
            st.plotly_chart(fs, use_container_width=True, config={"displayModeBar": False})
            st.markdown("\n".join(f"- <span style='color:{STATUS_COLORS[s]}'>●</span> **{s}**: {STATUS_HELP[s]}"
                                  for s in STATUS_ORDER), unsafe_allow_html=True)
            st.caption("Pilih stasiun di atas untuk melihat detail dan prediksinya.")

    # ---- priority list
    st.subheader("Stasiun yang perlu diperiksa lebih dulu")
    pr = lt[has_fc & lt["fresh"] & lt["is_installed"].fillna(False)].copy()
    if pr.empty:
        st.info("Daftar prioritas butuh data segar dan forecast yang valid; saat ini salah satunya tidak tersedia."
                + (" (Feed sedang tidak segar.)" if not (obs_age is not None and obs_age <= FRESH_S) else ""))
    else:
        pr["skor_berangkat"] = np.where(pr["is_renting"].fillna(False), pr["predicted_departures"] / pr["num_bikes_available"].clip(lower=1), np.nan)
        pr["skor_tiba"] = np.where(pr["is_returning"].fillna(False), pr["predicted_arrivals"] / pr["num_docks_available"].clip(lower=1), np.nan)
        pr["skor"] = pr[["skor_berangkat", "skor_tiba"]].max(axis=1)
        pr["risiko"] = np.where(pr["skor_berangkat"].fillna(-1) >= pr["skor_tiba"].fillna(-1), "bisa kehabisan sepeda", "bisa kehabisan dock")
        top = pr.sort_values("skor", ascending=False).head(10)
        st.dataframe(top[["station_name", "status", "risiko", "skor", "num_bikes_available", "num_docks_available",
                          "predicted_departures", "predicted_arrivals"]],
                     hide_index=True, use_container_width=True,
                     column_config={"station_name": "Stasiun", "status": "Status sekarang", "risiko": "Risiko jam berikut",
                                    "skor": st.column_config.ProgressColumn("Skor", format="%.2f", min_value=0,
                                                                            max_value=float(max(top["skor"].max(), 1.0))),
                                    "num_bikes_available": "Sepeda", "num_docks_available": "Dock",
                                    "predicted_departures": st.column_config.NumberColumn("Pred. berangkat", format="%.1f"),
                                    "predicted_arrivals": st.column_config.NumberColumn("Pred. tiba", format="%.1f")})
        st.caption("Skor = prediksi berangkat ÷ sepeda tersedia, atau prediksi tiba ÷ dock tersedia (ambil yang lebih besar). "
                   "Skor di atas 1 berarti prediksi permintaan melebihi stok saat ini. Ini rasio eksploratif, bukan probabilitas.")

    # ---- technical details, collapsed by default
    with st.expander("Detail teknis: kesegaran feed, window streaming, unduh data"):
        st.caption(f"Observasi tersaji terakhir: {local(last_obs)} · median umur data stasiun: "
                   f"{int(np.nanmedian(lt['source_age_s'])) if lt['source_age_s'].notna().any() else '—'} detik · "
                   f"stasiun tanpa riwayat (live-only): {int((~lt['mapped']).sum())} · "
                   f"kualitas tidak ok: {int((lt['quality_status'] != 'ok').sum())}. "
                   "Alur: GBFS → Kafka → Spark Structured Streaming → PostgreSQL.")
        if wn.empty:
            st.info("Belum ada window final: window baru ditulis setelah watermark (10 menit) melewati akhir window.")
        else:
            agg = wn.groupby("window_end_utc").agg(mean_bikes=("mean_bikes", "sum")).reset_index()
            agg["window_end_local"] = pd.to_datetime(agg["window_end_utc"], utc=True).dt.tz_convert(TZ)
            fw = go.Figure(go.Scatter(x=agg["window_end_local"], y=agg["mean_bikes"], mode="lines+markers",
                                      line=dict(width=2, color="#1c7ed6"), name="Σ rata-rata sepeda"))
            fw.update_layout(title="Total rata-rata sepeda tersedia per window 15 menit (slide 5 menit)",
                             xaxis_title=f"Akhir window ({TZ})", yaxis_title="sepeda", height=280, margin=dict(t=40, b=0))
            st.plotly_chart(fw, use_container_width=True)
            last_w = wn[wn["window_end_utc"] == wn["window_end_utc"].max()]
            st.caption(f"Window terakhir berakhir {local(last_w['window_end_utc'].iloc[0])}: {len(last_w)} stasiun, rata-rata "
                       f"{last_w['n_observations'].mean():.1f} observasi/stasiun (diharapkan {int(last_w['expected_observations'].iloc[0])}), "
                       f"proporsi observasi kosong {last_w['empty_obs_ratio'].mean():.1%} (proporsi observasi, bukan menit kosong pasti).")
        gj = {"type": "FeatureCollection", "generated_at_utc": now.isoformat(), "source": "GBFS via Kafka/Spark/PostgreSQL",
              "features": [{"type": "Feature", "geometry": {"type": "Point", "coordinates": [float(r.lon), float(r.lat)]},
                            "properties": {"station_id": r.station_id, "canonical_station_id": r.canonical_station_id,
                                           "name": r.station_name, "status": r.status,
                                           "bikes": None if pd.isna(r.num_bikes_available) else int(r.num_bikes_available),
                                           "ebikes": None if pd.isna(r.num_ebikes_available) else int(r.num_ebikes_available),
                                           "docks": None if pd.isna(r.num_docks_available) else int(r.num_docks_available),
                                           "is_renting": None if pd.isna(r.is_renting) else bool(r.is_renting),
                                           "observed_at_utc": str(r.observed_at_utc),
                                           "source_last_reported_utc": str(r.source_last_reported_utc),
                                           "fresh": bool(r.fresh)}}
                           for r in lt.dropna(subset=["lat", "lon"]).itertuples()]}
        st.download_button("Unduh status stasiun saat ini (GeoJSON)", json.dumps(gj, ensure_ascii=False, default=str),
                           file_name=f"jc_station_status_{now.strftime('%Y%m%dT%H%MZ')}.geojson", mime="application/geo+json")


with tab1:
    overview_live()

# ------------------------------------------------------------------ TAB 2
with tab2:
    try:
        ds = cached("dim_station")
    except Q.DBUnavailable as e:
        st.error(f"Database tidak dapat dihubungi: {e}"); st.stop()
    names = dict(zip(ds["canonical_station_id"], ds["station_name"]))
    st.caption("Semua grafik di tab ini berasal dari **arsip perjalanan historis (CSV JC-)**, bukan dari feed live. "
               "Internal-JC = asal **dan** tujuan sama-sama di Jersey City.")
    s_od, s_week, s_nmf, s_coh = st.tabs(["Rute terpopuler", "Jam sibuk mingguan", "Pola pasangan stasiun (NMF)",
                                          "Perjalanan lintas batas"])

    with s_od:
        f1c, f2c, f3c = st.columns([1, 1.4, 1.2])
        hours = f2c.slider("Jam keberangkatan", 0, 23, (0, 23))
        daytype = f3c.radio("Jenis hari", ["Semua", "Hari kerja", "Akhir pekan"], horizontal=True)
        filt = hours != (0, 23) or daytype != "Semua"
        period = f1c.selectbox("Periode", ["all", "reference", "train", "validation", "test"], index=0, disabled=filt,
                               format_func=lambda p: {"all": "Semua data", "reference": "Referensi (Jan–Mar 2025)",
                                                      "train": "Latih (Apr–Des 2025)", "validation": "Validasi (Jan–Mar 2026)",
                                                      "test": "Uji (Apr–Sep 2026)"}[p],
                               help="Nonaktif saat filter jam/hari dipakai (filter itu memakai seluruh periode).")
        try:
            if filt:
                wk = None if daytype == "Semua" else (daytype == "Akhir pekan")
                od = cached("top_od_filtered", list(range(hours[0], hours[1] + 1)), wk)
                sub = f"jam {hours[0]:02d}–{hours[1]:02d}, {daytype.lower()}"
            else:
                od = cached("top_od", period).head(15)
                sub = {"all": "semua data"}.get(period, f"periode {period}")
        except Q.DBUnavailable as e:
            st.error(f"Database tidak dapat dihubungi: {e}"); st.stop()
        if od.empty:
            st.info("Tidak ada perjalanan internal-JC untuk filter ini.")
        else:
            od["pair"] = od["origin_name"].fillna(od["origin_id"]) + " → " + od["destination_name"].fillna(od["destination_id"])
            top1 = od.iloc[0]
            st.markdown(f"Rute tersibuk ({sub}): **{top1['pair']}** dengan **{int(top1['trip_count']):,}** perjalanan. "
                        f"15 rute teratas = {int(od['trip_count'].sum()):,} perjalanan.")
            a, b = st.columns([1, 1], gap="medium")
            with a:
                fb = px.bar(od.iloc[::-1], x="trip_count", y="pair", orientation="h", height=520,
                            labels={"trip_count": "jumlah perjalanan", "pair": ""}, color_discrete_sequence=["#1c7ed6"])
                fb.update_layout(title="15 rute asal → tujuan teratas", margin=dict(t=40, l=0, r=0))
                st.plotly_chart(fb, use_container_width=True)
            with b:
                fl = go.Figure()
                for _, r in od.head(15).iterrows():
                    fl.add_trace(go.Scattermapbox(lat=[r["o_lat"], r["d_lat"]], lon=[r["o_lon"], r["d_lon"]], mode="lines",
                                                  line=dict(width=1 + 6 * r["trip_count"] / od["trip_count"].max(), color="#c92a2a"),
                                                  hovertext=f"{r['pair']}: {r['trip_count']}", hoverinfo="text", showlegend=False))
                fl.add_trace(go.Scattermapbox(lat=ds["lat"], lon=ds["lon"], mode="markers", marker=dict(size=6, color="#1c7ed6"),
                                              hovertext=ds["station_name"], hoverinfo="text", showlegend=False))
                fl.update_layout(mapbox=dict(style=basemap, center=dict(lat=float(ds["lat"].mean()), lon=float(ds["lon"].mean())), zoom=12),
                                 height=520, margin=dict(l=0, r=0, t=40, b=0), title="Di peta (garis lurus, bukan rute jalan)")
                st.plotly_chart(fl, use_container_width=True)
            st.caption("Arah A→B dan B→A dihitung terpisah. Garis makin tebal = makin banyak perjalanan.")

    with s_week:
        s1, s2 = st.columns([1, 2])
        target = s1.radio("Yang dihitung", ["departures", "arrivals"], horizontal=True,
                          format_func=lambda x: "Keberangkatan" if x == "departures" else "Kedatangan")
        station = s2.selectbox("Stasiun", ["(semua stasiun JC)"] + sorted(ds["canonical_station_id"], key=lambda s: names.get(s, s)),
                               format_func=lambda s: s if s.startswith("(") else f"{names.get(s, s)} ({s})")
        hm = cached("heatmap", None if station.startswith("(") else station)
        if hm.empty:
            st.info("Tidak ada data heatmap.")
        else:
            hm["mean"] = hm[target] / hm["covered_hours"].replace(0, np.nan)
            peak = hm.loc[hm["mean"].idxmax()]
            st.markdown(f"Paling sibuk: **{DOW[int(peak['local_dow'])]} jam {int(peak['local_hour']):02d}:00** "
                        f"(rata-rata {peak['mean']:.2f} {'keberangkatan' if target == 'departures' else 'kedatangan'} per stasiun per jam).")
            pv = hm.pivot(index="local_dow", columns="local_hour", values="mean").reindex(index=range(1, 8))
            fh = px.imshow(pv.values, x=list(range(24)), y=[DOW[d] for d in pv.index], color_continuous_scale="YlOrRd", aspect="auto",
                           labels=dict(x="Jam lokal (America/New_York)", y="Hari", color="per stasiun-jam"), height=360)
            fh.update_layout(title="Rata-rata perjalanan per stasiun-jam", margin=dict(t=45))
            st.plotly_chart(fh, use_container_width=True)
            st.caption("Makin gelap = makin ramai. Nilai = rata-rata per jam stasiun yang tercakup data (termasuk jam bernilai nol).")

    with s_nmf:
        pat, edges = cached("nmf")
        if pat.empty:
            st.info("Belum ada pola NMF.")
        else:
            kk = int(pat["k"].min())
            p = pat[pat["k"] == kk]
            st.markdown(f"NMF memecah semua perjalanan menjadi **{kk} pola** yang muncul berulang. Tiap pola punya dua sisi: "
                        "**kapan** terjadi (heatmap kiri) dan **antara stasiun mana** (peta kanan). Nama pola sengaja netral; "
                        "artinya dibaca dari jam dan rutenya.")
            nc1, nc2 = st.columns([1, 1.6])
            comp = nc1.selectbox("Pola", sorted(p["component"].unique()), format_func=lambda c: f"Pola {c + 1}")
            top_n = nc2.slider("Jumlah pasangan stasiun di peta", 5, 30, 15, key="nmf_top_n")
            a, b = st.columns([1, 1.2], gap="medium")
            with a:
                w = p[p["component"] == comp].sort_values("hour_of_week")["weight"].to_numpy().reshape(7, 24)
                fn = px.imshow(w, x=list(range(24)), y=[DOW[d] for d in range(1, 8)], color_continuous_scale="Blues", aspect="auto",
                               labels=dict(x="Jam lokal", y="Hari", color="bobot"), height=300)
                fn.update_layout(title=f"Kapan Pola {comp + 1} aktif", margin=dict(t=40))
                st.plotly_chart(fn, use_container_width=True)
                e = edges[(edges["k"] == kk) & (edges["component"] == comp)].head(8).copy()
                e["pasangan"] = e["origin_name"].fillna(e["origin_id"]) + " → " + e["destination_name"].fillna(e["destination_id"])
                st.dataframe(e[["rank", "pasangan", "weight"]], hide_index=True, use_container_width=True,
                             column_config={"rank": "#", "pasangan": "Pasangan stasiun", "weight": st.column_config.NumberColumn("Bobot", format="%.3f")})
            with b:
                et = edges[(edges["k"] == kk) & (edges["component"] == comp)].head(top_n).dropna(subset=["o_lat", "o_lon", "d_lat", "d_lon"])
                if et.empty:
                    st.info("Tidak ada pasangan dengan koordinat untuk ditampilkan di peta.")
                else:
                    wmax = float(et["weight"].max()) or 1.0
                    fm = go.Figure()
                    for r in et.itertuples():
                        fm.add_trace(go.Scattermapbox(
                            lon=[r.o_lon, r.d_lon], lat=[r.o_lat, r.d_lat], mode="lines",
                            line=dict(width=1 + 7 * float(r.weight) / wmax, color="rgba(28,126,214,0.6)"),
                            hoverinfo="text", showlegend=False,
                            text=f"#{r.rank}: {r.origin_name} → {r.destination_name} (bobot {r.weight:.3f})"))
                    pts = pd.concat([et[["origin_name", "o_lat", "o_lon"]].set_axis(["name", "lat", "lon"], axis=1),
                                     et[["destination_name", "d_lat", "d_lon"]].set_axis(["name", "lat", "lon"], axis=1)]
                                    ).drop_duplicates(subset=["lat", "lon"])
                    fm.add_trace(go.Scattermapbox(lon=pts["lon"], lat=pts["lat"], mode="markers", marker=dict(size=7, color="#c92a2a"),
                                                  hoverinfo="text", text=pts["name"].fillna("stasiun"), showlegend=False))
                    fm.update_layout(mapbox=dict(style=basemap, zoom=12.2,
                                                 center=dict(lat=float(pts["lat"].mean()), lon=float(pts["lon"].mean()))),
                                     title=f"Antara stasiun mana Pola {comp + 1} terjadi",
                                     margin=dict(l=0, r=0, t=40, b=0), height=520)
                    st.plotly_chart(fm, use_container_width=True)
            st.caption("Bobot adalah kekuatan pola, bukan jumlah perjalanan. Pola dipelajari dari perjalanan Jan–Mar 2025 "
                       "(blok referensi), sehingga stasiun yang dibuka setelahnya belum muncul.")

    with s_coh:
        ch = cached("cohorts")
        c5, c6 = st.columns([1, 1])
        c5.dataframe(ch.rename(columns={"cohort": "Kohort", "trips": "Perjalanan"}), hide_index=True, use_container_width=True)
        c6.markdown("Perjalanan dengan **satu ujung saja** di Jersey City (misalnya dari Hoboken) dihitung untuk stasiun "
                    "di sisi JC, tetapi dilaporkan terpisah di sini.\n\n‘unknown’ = stasiun yang wilayahnya tidak dapat "
                    "dibuktikan. Arsip JC- hanya memuat perjalanan yang tercatat di arsip tersebut.")

# ------------------------------------------------------------------ TAB 3
with tab3:
    try:
        mt = cached("metrics")
    except Q.DBUnavailable as e:
        st.error(f"Database tidak dapat dihubungi: {e}"); st.stop()
    if mt.empty:
        st.info("Belum ada metrik model.")
        st.stop()
    lab = mt["metric_label"].iloc[0]
    if lab == "SMOKE_ONLY":
        st.warning("Metrik berlabel SMOKE_ONLY: uji plumbing satu bulan (test 27–31 Jan 2025), bukan hasil penelitian/laporan.")
    eval_name = "walk-forward" if VARIANT == "f3" else "test"
    tgt = st.radio("Target", ["departures", "arrivals"], horizontal=True, key="t3",
                   format_func=lambda x: "Keberangkatan" if x == "departures" else "Kedatangan")
    tname = "keberangkatan" if tgt == "departures" else "kedatangan"
    allm = mt[(mt["target"] == tgt) & (mt["slice"] == "all")]
    test_mae = allm[(allm["split"] == EVAL_SPLIT) & (allm["metric"] == "mae")].sort_values("value")
    maes = dict(zip(test_mae["model_name"], test_mae["value"]))
    sel_name = (reg.get("selected") or {}).get(tgt, {}).get("name")

    # ---- headline cards
    if sel_name in maes and BASELINE in maes:
        d = maes[sel_name] - maes[BASELINE]
        hc = st.columns(3)
        hc[0].metric("Model yang dipakai", lbl(sel_name), help=f"nama teknis: {sel_name}")
        hc[1].metric(f"Rata-rata meleset ({eval_name})", f"{maes[sel_name]:.3f} perjalanan",
                     delta=f"{d:+.3f} vs baseline", delta_color="inverse",
                     help="MAE: selisih absolut rata-rata antara prediksi dan kenyataan, per stasiun per jam")
        hc[2].metric("Lebih baik dari baseline", f"{-d / maes[BASELINE]:.1%}",
                     help=f"baseline = {lbl(BASELINE)} (MAE {maes[BASELINE]:.3f})")
        st.markdown(f"Artinya, untuk satu stasiun dalam satu jam, prediksi {tname} model rata-rata meleset sekitar "
                    f"**{maes[sel_name]:.2f} perjalanan**. Ini dihitung dari "
                    + ("12 bulan uji (Okt 2025 – Sep 2026), dan tiap bulan diprediksi oleh model yang hanya melihat bulan-bulan sebelumnya."
                       if VARIANT == "f3" else "periode test."))
    elif len(test_mae):
        best = test_mae.iloc[0]
        st.markdown(f"MAE {eval_name} terendah: **{lbl(best['model_name'])}** = {best['value']:.3f}.")

    # ---- comparison with simple baselines and classical benchmarks (ADR-019), walk-forward and fresh holdout side by side
    BENCH = [BASELINE, "seasonal_naive_lag", "glm_poisson_f2recipe", "sarimax_s24_8w"]
    if VARIANT == "f3" and sel_name in maes:
        st.subheader("Dibandingkan dengan metode lain")
        ho = mt[(mt["target"] == tgt) & (mt["split"] == "holdout") & (mt["slice"] == "all") & (mt["metric"] == "mae")]
        ho_maes = dict(zip(ho["model_name"], ho["value"]))
        show_models = [m for m in BENCH if m in maes] + [sel_name]
        group = {BASELINE: "Baseline sederhana", "seasonal_naive_lag": "Baseline sederhana",
                 "glm_poisson_f2recipe": "Metode statistik klasik", "sarimax_s24_8w": "Metode statistik klasik"}
        comp = pd.DataFrame([{"model": lbl(m), "kelompok": group.get(m, "Model yang dipakai"), "evaluasi": ev, "MAE": v}
                             for m in show_models
                             for ev, v in (("Walk-forward 12 bulan", maes.get(m)), ("Bulan baru: Okt 2026", ho_maes.get(m)))
                             if v is not None])
        cc1, cc2 = st.columns([1.7, 1], gap="medium")
        with cc1:
            fcmp = px.bar(comp, x="MAE", y="model", color="evaluasi", barmode="group", orientation="h", text_auto=".3f",
                          category_orders={"model": [lbl(m) for m in show_models][::-1]},
                          color_discrete_map={"Walk-forward 12 bulan": "#1c7ed6", "Bulan baru: Okt 2026": "#f08c00"},
                          labels={"model": "", "MAE": "MAE (makin pendek makin baik)", "evaluasi": ""}, height=360)
            fcmp.update_layout(margin=dict(t=10, l=0, r=10), legend=dict(orientation="h", y=1.08, x=0))
            fcmp.update_traces(textposition="outside", cliponaxis=False)
            st.plotly_chart(fcmp, use_container_width=True)
        with cc2:
            bts = mt[(mt["target"] == tgt) & (mt["split"] == "walkforward") & (mt["slice"] == "paired_day_bootstrap")]
            lines = []
            for m in BENCH:
                if m not in maes:
                    continue
                rel = (maes[m] - maes[sel_name]) / maes[m]
                b = bts[bts["model_name"] == f"{sel_name} - {m}"].set_index("metric")["value"]
                if {"ci95_low", "ci95_high"} <= set(b.index):
                    sig = ("✅ beda nyata" if b["ci95_high"] < 0 else "❌ model kita lebih buruk" if b["ci95_low"] > 0
                           else "➖ belum terbukti beda")
                else:
                    sig = ""
                lines.append(f"- vs **{lbl(m)}**: meleset {abs(rel):.0%} {'lebih kecil' if rel > 0 else 'lebih besar'} {sig}")
            st.markdown(f"**{lbl(sel_name)}** dibanding:\n" + "\n".join(lines))
            if sel_name in ho_maes:
                st.markdown(f"**Uji bulan baru (Okt 2026)**: bulan ini belum pernah dilihat saat model dipilih. "
                            f"MAE {ho_maes[sel_name]:.3f}"
                            + (f" vs baseline {ho_maes[BASELINE]:.3f}." if BASELINE in ho_maes else "."))
            st.caption("‘Beda nyata’ = selang kepercayaan 95% bootstrap per hari tidak mencakup nol. Poisson GLM dan SARIMAX "
                       "adalah pembanding (ADR-019): tidak ikut pemilihan model dan tidak dipakai live.")

    if VARIANT == "f3":
        pf = mt[(mt["target"] == tgt) & (mt["split"] == "walkforward") & mt["slice"].str.startswith("fold=") & (mt["metric"] == "mae")].copy()
        if not pf.empty:
            pf["bulan"] = pf["slice"].str.slice(5)
            show = st.multiselect("Model di grafik per bulan", sorted(pf["model_name"].unique()), format_func=lbl,
                                  default=[m for m in (BASELINE, "sarimax_s24_8w", "glm_poisson_f2recipe", sel_name)
                                           if m in set(pf["model_name"])],
                                  key="fold_models")
            ff = go.Figure()
            for mname, g in pf[pf["model_name"].isin(show)].sort_values("bulan").groupby("model_name"):
                ff.add_trace(go.Scatter(x=g["bulan"], y=g["value"], mode="lines+markers", name=lbl(mname),
                                        line=dict(color=model_color(mname), width=2), marker=dict(size=8)))
            months = sorted(pf["bulan"].unique())
            post = [i for i, b in enumerate(months) if "2026-04" <= b <= "2026-09"]
            if post:   # category axis: shade by position so the band covers whole months
                ff.add_vrect(x0=post[0] - 0.5, x1=post[-1] + 0.5, fillcolor="#999999", opacity=0.12, line_width=0,
                             annotation_text="post-hoc (bulan test f1)", annotation_position="top left")
            ff.update_layout(title=f"Seberapa meleset tiap bulan — {tname} (makin rendah makin baik)", xaxis_title="bulan uji",
                             yaxis_title="MAE", xaxis=dict(type="category", categoryorder="array", categoryarray=months),
                             height=380, margin=dict(t=50), legend=dict(orientation="h", y=-0.25), hovermode="x unified")
            st.plotly_chart(ff, use_container_width=True)
            st.caption("Lonjakan Des 2025: jaringan bertambah dari 53 ke 77 stasiun (Agu–Des 2025), ditambah musim dingin.")

    st.subheader("Prediksi vs kenyataan")
    models = sorted(allm["model_name"].unique())
    default_pick = [m for m in models if m in ((BASELINE, sel_name) if VARIANT == "f3" else ("baseline",)) or m.startswith("gbt_base")]
    p1, p2 = st.columns([1.4, 1])
    pick = p1.multiselect("Model", models, default=default_pick, format_func=lbl, key="series_models")
    st_pick = p2.selectbox("Stasiun", ["(semua stasiun)"] + sorted(ds["canonical_station_id"], key=lambda s: names.get(s, s)), key="s3",
                           format_func=lambda s: s if s.startswith("(") else f"{names.get(s, s)} ({s})")
    ser = cached("test_series", tgt, pick or [BASELINE], None if st_pick.startswith("(") else st_pick)
    if ser.empty:
        st.info(f"Tidak ada prediksi {eval_name} untuk pilihan ini.")
    else:
        ser["t"] = pd.to_datetime(ser["hour_start_utc"], utc=True).dt.tz_convert(TZ)
        fl = go.Figure()
        act = ser.drop_duplicates("hour_start_utc")
        fl.add_trace(go.Scatter(x=act["t"], y=act["actual"], name="Kenyataan", line=dict(color="#222222", width=2)))
        for mname, g in ser.groupby("model_name"):
            fl.add_trace(go.Scatter(x=g["t"], y=g["prediction"], name=lbl(mname), line=dict(color=model_color(mname), width=2, dash="dot")))
        daily = (ser["granularity"] == "station_day").any()
        unit = "perjalanan per hari" if daily else "perjalanan per jam"
        fl.update_layout(xaxis_title=f"{'Tanggal' if daily else 'Jam'} ({TZ})", yaxis_title=unit, height=380,
                         margin=dict(t=20), legend=dict(orientation="h", y=-0.25), hovermode="x unified")
        st.plotly_chart(fl, use_container_width=True)
        st.caption("Garis hitam = perjalanan yang benar-benar tercatat (data historis, bukan GBFS); garis putus-putus = prediksi. "
                   + ("Per stasiun ditampilkan sebagai jumlah harian. " if daily else "")
                   + "Jam dengan label tidak lengkap (mis. ekor arsip) tidak dievaluasi.")

    with st.expander("Tabel lengkap semua kandidat model"):
        tbl = allm.pivot_table(index="model_name", columns=["split", "metric"], values="value")
        tbl.columns = [f"{s} {m.upper()}" for s, m in tbl.columns]
        tbl.index = [f"{lbl(i)} ({i})" for i in tbl.index]
        st.dataframe(tbl.round(4).astype(object).where(tbl.notna(), "—"), use_container_width=True)
        if VARIANT == "f3":
            st.caption("Walk-forward: untuk tiap bulan uji m, setiap kandidat di-fit pada semua bulan sebelum m lalu memprediksi m; "
                       "angka di atas gabungan 12 bulan. MEAN_ACTUAL vs MEAN_PRED menunjukkan bias. Aturan pilih: MAE gabungan "
                       "terendah; kandidat jaringan (f3b) hanya dipakai jika lolos aturan adopsi ADR-017.")
        else:
            fams = ("RF/GBT × {f1-kontrol, +libur, +cuaca, +cuaca+libur}" if VARIANT == "f2" else "RF, RF+NMF, GBT, GBT+NMF")
            st.caption(f"Semua kandidat dinilai di validation; hanya baseline dan kandidat terbaik per keluarga ({fams}) "
                       "yang di-refit dan diuji pada test. '—' = tidak diuji pada test (sesuai protokol, bukan data hilang).")

    with st.expander("Apakah perbedaannya nyata? (paired day bootstrap, CI 95%)"):
        for split_, title in ((EVAL_SPLIT, f"Evaluasi {eval_name}"), ("holdout", "Uji bulan baru (Okt 2026)")):
            bt = (mt[(mt["target"] == tgt) & (mt["split"] == split_) & (mt["slice"] == "paired_day_bootstrap")]
                  .pivot_table(index=["model_name", "n"], columns="metric", values="value").reset_index())
            if bt.empty:
                continue
            st.markdown(f"**{title}**")
            bt["kesimpulan"] = np.where(bt["ci95_high"] < 0, "A lebih baik", np.where(bt["ci95_low"] > 0, "B lebih baik", "tidak ada bukti beda"))
            bt["model_name"] = [" − ".join(lbl(x) for x in s.split(" - ")) for s in bt["model_name"]]
            bt = bt.rename(columns={"model_name": "perbandingan (A − B)", "n": "hari", "mae_diff": "selisih MAE", "ci95_low": "CI bawah", "ci95_high": "CI atas"})
            st.dataframe(bt.round(4), hide_index=True, use_container_width=True)
        st.caption("Selisih negatif = A lebih baik. Jika selang CI mencakup 0, sampel ini tidak cukup untuk menyatakan ada perbedaan.")

    sl = mt[(mt["target"] == tgt) & (mt["split"] == EVAL_SPLIT) & mt["slice"].str.contains("=") & (mt["metric"] == "mae")]
    if not sl.empty:
        with st.expander("MAE per irisan (bulan, musim, jam sibuk, kelompok volume)"):
            st.dataframe(sl.pivot_table(index="slice", columns="model_name", values="value").round(3).rename(columns=lbl),
                         use_container_width=True)
