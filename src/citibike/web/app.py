"""Streamlit dashboard: Citi Bike Jersey City — Trip Flow Forecasting and Real Time Station Monitoring.

Three views: Overview & Monitoring (live GBFS state + next-hour forecast + priority list),
Historical Mobility (top internal-JC OD, weekly heatmap, boundary cohorts, NMF patterns),
Model Evaluation (test metrics, actual vs predicted, NMF ablation). All data from PostgreSQL serving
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
DOW = {1: "Min", 2: "Sen", 3: "Sel", 4: "Rab", 5: "Kam", 6: "Jum", 7: "Sab"}
MODEL_COLORS = {"actual": "#222222", "baseline": "#9e9e9e", "rf_base_c0": "#1f77b4", "rf_nmf4_c0": "#6baed6",
                "gbt_base_c0": "#d62728", "gbt_nmf4_c0": "#ff9896",
                # f3 walk-forward candidates
                "f1_reference_baseline": "#9e9e9e", "seasonal_naive_lag": "#bcbd22", "gbt_f2recipe": "#d62728",
                "gbt_f3core": "#1f77b4", "gbt_f3wx": "#9467bd", "gbt_f3wxhol": "#2ca02c"}

st.set_page_config(page_title="Citi Bike Jersey City", page_icon="🚲", layout="wide")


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


def local(ts):
    if ts is None or (isinstance(ts, float) and np.isnan(ts)) or pd.isna(ts):
        return "—"
    return pd.Timestamp(ts).tz_convert(TZ).strftime("%Y-%m-%d %H:%M %Z")


def age_s(ts, now):
    return None if ts is None or pd.isna(ts) else (now - pd.Timestamp(ts).to_pydatetime()).total_seconds()


# ------------------------------------------------------------------ header / status banner
now = datetime.now(timezone.utc)
try:
    am = cached("active_model")
    exp = cached("export_info")
    col = live("collector_last")
except Q.DBUnavailable as e:
    st.title("Citi Bike Jersey City")
    st.error(f"Database serving tidak dapat dihubungi ({e}). Data tidak ditampilkan agar tidak menyesatkan; "
             "coba lagi setelah layanan PostgreSQL pulih.")
    st.stop()

reg = json.loads(am.iloc[0]["registry"]) if len(am) and isinstance(am.iloc[0]["registry"], str) else (am.iloc[0]["registry"] if len(am) else {})
last_obs = col.iloc[0]["last_obs"] if len(col) else None
obs_age = age_s(last_obs, now)
if last_obs is None or pd.isna(last_obs):
    status, color = "OFFLINE — belum ada observasi live", "red"
elif obs_age <= FRESH_S:
    status, color = f"LIVE — observasi terakhir {int(obs_age)} detik lalu", "green"
else:
    status, color = f"STALE — observasi terakhir {int(obs_age // 60)} menit lalu (> {FRESH_S // 60} menit)", "orange"

VARIANT = Q.VARIANT
EVAL_SPLIT = "walkforward" if VARIANT == "f3" else "test"            # split shown in the Model Evaluation tab
BASELINE = "f1_reference_baseline" if VARIANT == "f3" else "baseline"
st.title("🚲 Citi Bike Jersey City — Trip Flow Forecasting & Real-Time Station Monitoring"
         + {"f2": " · Model f2 (+ cuaca & hari libur)", "f3": " · Model f3 (walk-forward bulanan)"}.get(VARIANT, ""))
if VARIANT == "f3":
    st.info("Dashboard varian **f3**: model dipilih dengan **walk-forward validation bulanan** (12 fold, Okt 2025 – Sep 2026, "
            "expanding window) lalu di-fit ulang pada semua bulan s/d Sep 2026. Fitur: pola stasiun f1 + **cuaca per jam** "
            "(prakiraan Open-Meteo saat forecast dibuat). Status stasiun live identik dengan dashboard f1; yang berbeda hanya "
            "model forecast, daftar prioritas, dan tab Model Evaluation. Fold Apr–Sep 2026 berlabel post-hoc (bulan test f1); "
            "holdout baru = arsip Okt 2026 ke atas.")
    try:   # honest headline from the walk-forward metrics: selected model vs the f1 reference-profile baseline
        _m = cached("metrics")
        _t = _m[(_m["split"] == "walkforward") & (_m["slice"] == "all") & (_m["metric"] == "mae") & (_m["target"] == "departures")]
        _sel = (reg.get("selected") or {}).get("departures", {}).get("name")
        _v = dict(zip(_t["model_name"], _t["value"]))
        if _sel in _v and BASELINE in _v:
            _d = _v[_sel] - _v[BASELINE]
            (st.success if _d < 0 else st.warning)(
                f"Walk-forward 12 fold (keberangkatan): model terpilih `{_sel}` MAE {_v[_sel]:.3f} vs baseline profil f1 "
                f"{_v[BASELINE]:.3f} ({_d:+.3f}, {_d / _v[BASELINE]:+.1%}). Ini evaluasi per bulan dengan model yang di-fit ulang "
                "tiap bulan, berbeda dari test beku f1/f2; belum ada holdout baru untuk model final.")
    except Q.DBUnavailable:
        pass
    st.sidebar.caption("Weather data by Open-Meteo.com (CC BY 4.0).")
if VARIANT == "f2":
    st.info("Dashboard varian **f2**: forecast memakai model dengan fitur tambahan **cuaca per jam** (prakiraan Open-Meteo "
            "yang diambil saat forecast dibuat) dan **hari libur federal AS**. Status stasiun live identik dengan dashboard "
            "f1; yang berbeda hanya model forecast, daftar prioritas, dan tab Model Evaluation. Metrik test f2 berlabel "
            "POST_HOC karena bulan test sudah pernah dibuka untuk f1.")
    try:   # honest headline from the f2 test metrics: selected f2 model vs the f1-feature control in the same run
        _m = cached("metrics")
        _t = _m[(_m["split"] == "test") & (_m["slice"] == "all") & (_m["metric"] == "mae") & (_m["target"] == "departures")]
        _sel = (reg.get("selected") or {}).get("departures", {}).get("name")
        _v = dict(zip(_t["model_name"], _t["value"]))
        if _sel in _v and "rf_base_c1" in _v:
            _d = _v[_sel] - _v["rf_base_c1"]
            (st.warning if _d > 0 else st.success)(
                f"Hasil test (Apr–Sep 2026, keberangkatan): model f2 terpilih `{_sel}` MAE {_v[_sel]:.3f} vs kontrol fitur f1 "
                f"`rf_base_c1` {_v['rf_base_c1']:.3f} ({_d:+.3f}). "
                + ("Model dengan cuaca **lebih buruk** di test walau jauh lebih baik di validasi musim dingin: pergeseran level "
                   "akibat penambahan stasiun tercampur dengan efek suhu. Dashboard ini ditampilkan sebagai pembanding, bukan pengganti f1."
                   if _d > 0 else "Model dengan cuaca lebih baik di test."))
    except Q.DBUnavailable:
        pass
    st.sidebar.caption("Weather data by Open-Meteo.com (CC BY 4.0).")
elif VARIANT == "f1" and MODE == "jc_full":
    st.caption("Varian f1 (tanpa cuaca). Varian dengan cuaca & hari libur tersedia di dashboard f2; "
               "model hasil walk-forward bulanan di dashboard f3.")
c1, c2, c3, c4 = st.columns([1.2, 1.4, 1.6, 1.8])
c1.markdown(f"**Cakupan:** Jersey City only  \n**Mode:** `{MODE}`")
ref_iv = reg.get("reference_interval_local") or ["—"]
c2.markdown(f"**Periode historis model:** {ref_iv[0]} … {reg.get('fitting_cutoff_local', '—')} (cutoff fit, eksklusif)  \n"
            f"**Dataset:** `{exp.iloc[0]['dataset_version'] if len(exp) else '—'}`")
c3.markdown(f"**Model:** `{reg.get('model_version', '—')}`  \n**Label:** `{reg.get('metric_label', '—')}` · `{reg.get('live_label', '—')}`")


def status_text(last, now_):
    a = age_s(last, now_)
    if last is None or pd.isna(last):
        return ":red[OFFLINE — belum ada observasi live]"
    if a <= FRESH_S:
        return f":green[LIVE — observasi terakhir {int(a)} detik lalu]"
    return f":orange[STALE — observasi terakhir {int(a // 60)} menit lalu (> {FRESH_S // 60} menit)]"


@st.fragment(run_every=REFRESH_S)
def live_badge():
    now_ = datetime.now(timezone.utc)
    try:
        c = live("collector_last")
    except Q.DBUnavailable:
        st.markdown("**Status live:** :red[database tidak dapat dihubungi]")
        return
    st.markdown(f"**Status live:** {status_text(c.iloc[0]['last_obs'] if len(c) else None, now_)}  \n"
                f"**Waktu tampil:** {local(pd.Timestamp(now_))} · auto-refresh {REFRESH_S} s")


with c4:
    live_badge()
if reg.get("live_label") == "MODEL_DEMO_ONLY":
    st.warning("Mode smoke: model dilatih dari Januari 2025 (3 minggu) dan dipakai pada data live 2026 hanya untuk demo "
               "integrasi pipeline. Ranking/forecast BUKAN saran operasional tervalidasi.")

with st.expander("Untuk siapa dashboard ini & cara pakai", expanded=True):
    st.markdown(
        "| Sebagai | Saya ingin | Agar | Buka bagian |\n"
        "|---|---|---|---|\n"
        "| Petugas penyeimbangan sepeda | tahu stasiun mana yang hampir kosong atau penuh | truk bisa dijadwalkan ke stasiun yang tepat | 1 · Pantau sekarang: peta, filter, Prioritas |\n"
        "| Pengguna sepeda | cek apakah stasiun dekat saya masih punya sepeda atau dock | tidak perlu datang ke stasiun yang kosong | 1 · Pantau sekarang: cari stasiun |\n"
        "| Analis / dosen | melihat pola perjalanan dan seberapa akurat modelnya | menilai dasar dan batas hasil | 2 · Pola mobilitas, 3 · Akurasi model |\n\n"
        "**Cara pakai:** (1) pilih tampilan peta di bawah; (2) cari stasiun atau pilih filter; (3) lihat detail stasiun "
        "di bawah peta. Persona di atas adalah perkiraan pengguna untuk merancang dashboard, bukan hasil survei.")

# Carto GL style memakai API key dari env CARTO_API_KEY (disimpan di infra/.env di server, tidak di repo).
# Tanpa key, pilihan Carto tidak ditampilkan karena tile-nya diberi watermark "API KEY REQUIRED".
CARTO_KEY = os.environ.get("CARTO_API_KEY", "").strip()
BASEMAPS = {"OpenStreetMap": "open-street-map"}
if CARTO_KEY:
    BASEMAPS["Carto Positron (terang)"] = f"https://basemaps.cartocdn.com/gl/positron-gl-style/style.json?key={CARTO_KEY}"
    BASEMAPS["Carto Darkmatter (gelap)"] = f"https://basemaps.cartocdn.com/gl/dark-matter-gl-style/style.json?key={CARTO_KEY}"
basemap = BASEMAPS[st.radio("Tampilan peta (berlaku untuk semua peta di dashboard)", list(BASEMAPS),
                            index=1 if CARTO_KEY else 0, horizontal=True, key="basemap")]
st.caption("Peta dasar © OpenStreetMap contributors (ODbL); gaya Carto © CARTO. Tile dimuat oleh browser penonton.")

tab1, tab2, tab3 = st.tabs(["1 · Pantau sekarang", "2 · Pola mobilitas", "3 · Akurasi model"])

# ------------------------------------------------------------------ TAB 1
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
    else:
        lt["source_age_s"] = [age_s(t, now) for t in lt["source_last_reported_utc"]]
        lt["fresh"] = (lt["source_age_s"].fillna(1e12) <= FRESH_S) & (obs_age is not None and obs_age <= FRESH_S)
        lt["mapped"] = lt["canonical_station_id"].notna()
        k = st.columns(6)
        k[0].metric("Stasiun JC (live feed)", len(lt), help="station_status yang ter-join dengan metadata JC District")
        k[1].metric("Sepeda tersedia", int(lt["num_bikes_available"].fillna(0).sum()))
        k[2].metric("E-bike tersedia", int(lt["num_ebikes_available"].fillna(0).sum()), help="subset dari sepeda tersedia")
        k[3].metric("Dock tersedia", int(lt["num_docks_available"].fillna(0).sum()))
        k[4].metric("Stasiun kosong (0 sepeda)", int((lt["num_bikes_available"] == 0).sum()))
        k[5].metric("Stasiun penuh (0 dock)", int((lt["num_docks_available"] == 0).sum()))
        st.caption(f"Fetch sukses terakhir (observed_at): {local(last_obs)} · median umur sumber (last_reported): "
                   f"{int(np.nanmedian(lt['source_age_s'])) if lt['source_age_s'].notna().any() else '—'} detik · "
                   f"tanpa pemetaan historis (live-only): {int((~lt['mapped']).sum())} stasiun · "
                   f"kualitas tidak ok: {int((lt['quality_status'] != 'ok').sum())}")

        has_fc = lt["predicted_departures"].notna()
        if len(fr):
            f0 = fr.iloc[0]
            upcoming = pd.Timestamp(f0["target_start_utc"]).to_pydatetime() > now
            label = "Forecast jam penuh berikutnya" if upcoming else "Forecast untuk jam yang sedang berjalan (diterbitkan sebelum jam dimulai; forecast jam berikutnya belum terbit)"
            st.markdown(f"**{label}:** target {local(f0['target_start_utc'])} – "
                        f"{local(pd.Timestamp(f0['target_start_utc']) + pd.Timedelta(hours=1))} · dibuat {local(f0['generated_at_utc'])} · "
                        f"model `{f0['model_version']}` · {int(has_fc.sum())} stasiun punya forecast")
        else:
            st.info("Forecast untuk jam berikutnya belum tersedia atau sudah kedaluwarsa (scheduler berjalan setiap jam).")

        lt["hover_fc"] = np.where(has_fc, "Prediksi jam target: " + lt["predicted_departures"].round(2).astype(str) + " berangkat / "
                                  + lt["predicted_arrivals"].round(2).astype(str) + " tiba",
                                  np.where(lt["mapped"], "forecast tidak tersedia", "stasiun live-only: model belum mengenali (forecast tidak tersedia)"))
        names_sorted = sorted(lt["station_name"].dropna().unique())
        fcol1, fcol2 = st.columns([2, 3])
        pick = fcol1.selectbox("Cari stasiun", ["— semua stasiun —"] + list(names_sorted), key="pick_station",
                               help="Pilih satu stasiun untuk melihat detailnya di bawah peta dan menyorotnya di peta.")
        view = fcol2.radio("Tampilkan di peta", ["Semua", "Hampir kosong (≤ 3 sepeda)", "Hampir penuh (≤ 3 dock)"],
                           horizontal=True, key="filter_status")
        sel = lt[lt["station_name"] == pick].head(1) if not pick.startswith("—") else lt.iloc[0:0]
        m = lt.dropna(subset=["lat", "lon"]).copy()
        m["bikes"] = m["num_bikes_available"].fillna(0)
        m["bikes_off"] = m["num_bikes_disabled"].fillna(0).astype(int)
        m["docks_off"] = m["num_docks_disabled"].fillna(0).astype(int)
        m["slot_lain"] = (m["capacity"].fillna(0) - m["bikes"] - m["num_docks_available"].fillna(0)
                          - m["bikes_off"] - m["docks_off"]).clip(lower=0).astype(int)
        m["status_txt"] = np.where(m["fresh"], "fresh", "stale/unknown")
        if view.startswith("Hampir kosong"):
            m = m[m["bikes"] <= 3]
        elif view.startswith("Hampir penuh"):
            m = m[m["num_docks_available"].fillna(0) <= 3]
        fig = px.scatter_mapbox(m, lat="lat", lon="lon", color="bikes", size=m["capacity"].fillna(5).clip(lower=5),
                             color_continuous_scale="Viridis", zoom=12.3, height=520, mapbox_style=basemap,
                             hover_name="station_name",
                             hover_data={"bikes": True, "num_ebikes_available": True, "num_docks_available": True,
                                         "is_renting": True, "is_returning": True, "status_txt": True, "hover_fc": True,
                                         "capacity": True, "bikes_off": True, "docks_off": True, "slot_lain": True,
                                         "lat": False, "lon": False},
                             labels={"bikes": "Sepeda tersedia", "num_ebikes_available": "E-bike", "num_docks_available": "Dock tersedia",
                                     "capacity": "Kapasitas (ukuran titik)", "bikes_off": "Sepeda rusak/nonaktif",
                                     "docks_off": "Dock rusak/nonaktif", "slot_lain": "Slot tidak dilaporkan feed",
                                     "status_txt": "Freshness", "hover_fc": "Forecast"})
        fig.update_layout(title="Peta stasiun Jersey City — sepeda tersedia saat ini (warna) dan kapasitas (ukuran)",
                          margin=dict(l=0, r=0, t=40, b=0))
        if len(sel) and pd.notna(sel.iloc[0]["lat"]) and pd.notna(sel.iloc[0]["lon"]):
            fig.add_trace(go.Scattermapbox(lat=[sel.iloc[0]["lat"]], lon=[sel.iloc[0]["lon"]], mode="markers",
                                           marker=dict(size=28, color="#111111", opacity=0.35),
                                           hoverinfo="skip", showlegend=False))
        st.plotly_chart(fig, use_container_width=True)
        st.caption("Sumber: GBFS station_status ⨝ station_information (JC District), via Kafka → Spark Streaming → PostgreSQL. "
                   "Pertanyaan: stasiun mana yang sedang kosong/penuh sekarang?")
        st.caption("Cara membaca: ukuran titik = kapasitas total stasiun (semua slot, termasuk yang rusak/nonaktif). "
                   "Sepeda tersedia dan dock tersedia hanya menghitung yang bisa dipakai sekarang. Sepeda dan dock yang "
                   "rusak/nonaktif dilaporkan terpisah. 'Slot tidak dilaporkan feed' adalah sisa selisih yang tidak dijelaskan "
                   "oleh field GBFS; penyebab pastinya tidak diketahui dari data.")
        gj = {"type": "FeatureCollection", "generated_at_utc": now.isoformat(), "source": "GBFS via Kafka/Spark/PostgreSQL",
              "features": [{"type": "Feature", "geometry": {"type": "Point", "coordinates": [float(r.lon), float(r.lat)]},
                            "properties": {"station_id": r.station_id, "canonical_station_id": r.canonical_station_id,
                                           "name": r.station_name,
                                           "bikes": None if pd.isna(r.num_bikes_available) else int(r.num_bikes_available),
                                           "ebikes": None if pd.isna(r.num_ebikes_available) else int(r.num_ebikes_available),
                                           "docks": None if pd.isna(r.num_docks_available) else int(r.num_docks_available),
                                           "is_renting": None if pd.isna(r.is_renting) else bool(r.is_renting),
                                           "observed_at_utc": str(r.observed_at_utc),
                                           "source_last_reported_utc": str(r.source_last_reported_utc),
                                           "fresh": bool(r.fresh)}} for r in m.itertuples()]}
        st.download_button("Unduh status stasiun saat ini (GeoJSON)", json.dumps(gj, ensure_ascii=False, default=str),
                           file_name=f"jc_station_status_{now.strftime('%Y%m%dT%H%MZ')}.geojson", mime="application/geo+json")

        if len(sel):
            r = sel.iloc[0]

            def _i(v):
                return int(v) if pd.notna(v) else 0
            cap = None if pd.isna(r["capacity"]) else int(r["capacity"])
            b, d = _i(r["num_bikes_available"]), _i(r["num_docks_available"])
            bo, do_ = _i(r["num_bikes_disabled"]), _i(r["num_docks_disabled"])
            st.subheader(f"Detail stasiun: {r['station_name']}")
            kc = st.columns(6)
            kc[0].metric("Kapasitas", cap if cap is not None else "—", help="ukuran titik di peta")
            kc[1].metric("Sepeda tersedia", b, help="termasuk e-bike")
            kc[2].metric("E-bike", _i(r["num_ebikes_available"]), help="bagian dari sepeda tersedia")
            kc[3].metric("Dock tersedia", d, help="slot kosong untuk mengembalikan sepeda")
            kc[4].metric("Rusak/nonaktif", f"{bo} sepeda · {do_} dock")
            if pd.notna(r["predicted_departures"]) and pd.notna(r["predicted_arrivals"]):
                kc[5].metric("Prediksi jam berikut", f"↑ {r['predicted_departures']:.1f} · ↓ {r['predicted_arrivals']:.1f}",
                             help="↑ berangkat · ↓ tiba, untuk jam target forecast")
            else:
                kc[5].metric("Prediksi jam berikut", "—", help="stasiun ini tidak punya forecast")
            if cap is not None:
                tot = b + d + bo + do_
                if tot > cap:
                    st.warning(f"Angka feed tidak konsisten: {b} sepeda + {d} dock + {bo + do_} rusak = {tot}, lebih dari "
                               f"kapasitas {cap} (selisih +{tot - cap}). Dashboard hanya menampilkan angka dari feed; "
                               "sumber selisihnya belum diketahui.")
                else:
                    st.caption(f"Cek angka: {b} sepeda + {d} dock + {bo + do_} rusak/nonaktif = {tot} dari kapasitas {cap}; "
                               f"{cap - tot} slot tidak dilaporkan feed.")

        st.subheader("Prioritas pemeriksaan stasiun (eksploratif)")
        pr = lt[has_fc & lt["fresh"] & lt["is_installed"].fillna(False)].copy()
        if pr.empty:
            st.info("Tidak ada stasiun dengan data fresh DAN forecast valid saat ini, sehingga prioritas tidak dihitung. "
                    + ("(Feed stale.)" if not (obs_age is not None and obs_age <= FRESH_S) else ""))
        else:
            pr["skor_berangkat"] = np.where(pr["is_renting"].fillna(False), pr["predicted_departures"] / pr["num_bikes_available"].clip(lower=1), np.nan)
            pr["skor_tiba"] = np.where(pr["is_returning"].fillna(False), pr["predicted_arrivals"] / pr["num_docks_available"].clip(lower=1), np.nan)
            pr["skor"] = pr[["skor_berangkat", "skor_tiba"]].max(axis=1)
            pr["alasan"] = np.where(pr["skor_berangkat"].fillna(-1) >= pr["skor_tiba"].fillna(-1),
                                    "prediksi berangkat " + pr["predicted_departures"].round(2).astype(str) + " / sepeda " + pr["num_bikes_available"].astype(str),
                                    "prediksi tiba " + pr["predicted_arrivals"].round(2).astype(str) + " / dock " + pr["num_docks_available"].astype(str))
            top = pr.sort_values("skor", ascending=False).head(10)
            st.dataframe(top[["station_name", "skor", "alasan", "num_bikes_available", "num_docks_available", "predicted_departures",
                              "predicted_arrivals"]].rename(columns={"station_name": "Stasiun", "skor": "Skor",
                              "alasan": "Alasan (pembilang / penyebut)", "num_bikes_available": "Sepeda", "num_docks_available": "Dock",
                              "predicted_departures": "Pred. berangkat", "predicted_arrivals": "Pred. tiba"}),
                         hide_index=True, use_container_width=True)
            st.caption("Skor = max(prediksi berangkat ÷ max(sepeda,1), prediksi tiba ÷ max(dock,1)) untuk jam target. "
                       "Ini rasio eksploratif, bukan probabilitas dan bukan waktu pasti stasiun kosong/penuh.")

        st.subheader("Window streaming 15 menit (slide 5 menit) yang sudah final")
        if wn.empty:
            st.info("Belum ada window final: window baru ditulis setelah watermark (10 menit) melewati akhir window.")
        else:
            agg = wn.groupby("window_end_utc").agg(mean_bikes=("mean_bikes", "sum"), empty_ratio=("empty_obs_ratio", "mean"),
                                                   n_obs=("n_observations", "mean"), stations=("station_id", "nunique")).reset_index()
            agg["window_end_local"] = pd.to_datetime(agg["window_end_utc"], utc=True).dt.tz_convert(TZ)
            fw = go.Figure()
            fw.add_trace(go.Scatter(x=agg["window_end_local"], y=agg["mean_bikes"], mode="lines+markers", name="Σ rata-rata sepeda"))
            fw.update_layout(title="Total rata-rata sepeda tersedia per window (semua stasiun JC)", xaxis_title=f"Akhir window ({TZ})",
                             yaxis_title="sepeda", height=320, margin=dict(t=40, b=0))
            st.plotly_chart(fw, use_container_width=True)
            last_w = wn[wn["window_end_utc"] == wn["window_end_utc"].max()]
            st.caption(f"Window terakhir berakhir {local(last_w['window_end_utc'].iloc[0])}: {len(last_w)} stasiun, rata-rata "
                       f"{last_w['n_observations'].mean():.1f} observasi/stasiun (diharapkan {int(last_w['expected_observations'].iloc[0])}), "
                       f"proporsi observasi kosong rata-rata {last_w['empty_obs_ratio'].mean():.1%}. "
                       "‘Proporsi observasi’, bukan menit kosong pasti.")

with tab1:
    overview_live()

# ------------------------------------------------------------------ TAB 2
with tab2:
    try:
        ds = cached("dim_station")
    except Q.DBUnavailable as e:
        st.error(f"Database tidak dapat dihubungi: {e}"); st.stop()
    names = dict(zip(ds["canonical_station_id"], ds["station_name"]))
    st.markdown("Arus historis dari **data perjalanan (CSV JC-)**, bukan dari GBFS. Internal-JC OD = asal **dan** tujuan di Jersey City.")
    a, b = st.columns([1, 1])
    with a:
        period = st.selectbox("Periode", ["all", "reference", "train", "validation", "test"], index=0)
        hours = st.slider("Jam lokal keberangkatan (untuk filter jam)", 0, 23, (0, 23))
        daytype = st.radio("Jenis hari", ["Semua", "Hari kerja", "Akhir pekan"], horizontal=True)
    filt = hours != (0, 23) or daytype != "Semua"
    try:
        if filt:
            wk = None if daytype == "Semua" else (daytype == "Akhir pekan")
            od = cached("top_od_filtered", list(range(hours[0], hours[1] + 1)), wk)
            sub = f"filter jam {hours[0]:02d}–{hours[1]:02d}, {daytype.lower()} (seluruh periode data)"
        else:
            od = cached("top_od", period).head(15)
            sub = f"periode {period}"
    except Q.DBUnavailable as e:
        st.error(f"Database tidak dapat dihubungi: {e}"); st.stop()
    if od.empty:
        st.info("Tidak ada perjalanan internal-JC untuk filter ini.")
    else:
        od["pair"] = od["origin_name"].fillna(od["origin_id"]) + " → " + od["destination_name"].fillna(od["destination_id"])
        fb = px.bar(od.iloc[::-1], x="trip_count", y="pair", orientation="h", height=520,
                    labels={"trip_count": "jumlah perjalanan", "pair": ""}, color_discrete_sequence=["#1f77b4"])
        fb.update_layout(title=f"15 pasangan asal→tujuan internal-JC teratas ({sub})", margin=dict(t=40))
        with b:
            fl = go.Figure()
            for _, r in od.head(15).iterrows():
                fl.add_trace(go.Scattermapbox(lat=[r["o_lat"], r["d_lat"]], lon=[r["o_lon"], r["d_lon"]], mode="lines",
                                           line=dict(width=1 + 6 * r["trip_count"] / od["trip_count"].max(), color="#d62728"),
                                           hovertext=f"{r['pair']}: {r['trip_count']}", hoverinfo="text", showlegend=False))
            fl.add_trace(go.Scattermapbox(lat=ds["lat"], lon=ds["lon"], mode="markers", marker=dict(size=6, color="#1f77b4"),
                                       hovertext=ds["station_name"], hoverinfo="text", showlegend=False))
            fl.update_layout(mapbox=dict(style=basemap, center=dict(lat=float(ds["lat"].mean()), lon=float(ds["lon"].mean())), zoom=12),
                             height=520, margin=dict(l=0, r=0, t=40, b=0), title="Garis lurus asal→tujuan (bukan rute jalan)")
            st.plotly_chart(fl, use_container_width=True)
        st.plotly_chart(fb, use_container_width=True)
        top1 = od.iloc[0]
        st.caption(f"Insight (query aktual): pasangan teratas {top1['pair']} dengan {int(top1['trip_count'])} perjalanan; "
                   f"15 pasangan teratas = {int(od['trip_count'].sum())} perjalanan. Arah A→B dan B→A dihitung terpisah.")

    st.subheader("Pola mingguan: rata-rata per station-hour tercakup")
    s1, s2 = st.columns([1, 1])
    target = s1.radio("Target", ["departures", "arrivals"], horizontal=True, format_func=lambda x: "Keberangkatan" if x == "departures" else "Kedatangan")
    station = s2.selectbox("Stasiun", ["(semua stasiun JC)"] + sorted(ds["canonical_station_id"], key=lambda s: names.get(s, s)),
                           format_func=lambda s: s if s.startswith("(") else f"{names.get(s, s)} ({s})")
    hm = cached("heatmap", None if station.startswith("(") else station)
    if hm.empty:
        st.info("Tidak ada data heatmap.")
    else:
        hm["mean"] = hm[target] / hm["covered_hours"].replace(0, np.nan)
        pv = hm.pivot(index="local_dow", columns="local_hour", values="mean").reindex(index=range(1, 8))
        fh = px.imshow(pv.values, x=list(range(24)), y=[DOW[d] for d in pv.index], color_continuous_scale="YlOrRd", aspect="auto",
                       labels=dict(x="Jam lokal (America/New_York)", y="Hari", color="perjalanan / station-hour"), height=330)
        fh.update_layout(title=f"Rata-rata {'keberangkatan' if target == 'departures' else 'kedatangan'} per jam & hari — "
                               f"{'semua stasiun' if station.startswith('(') else names.get(station, station)}", margin=dict(t=40))
        st.plotly_chart(fh, use_container_width=True)
        peak = hm.loc[hm["mean"].idxmax()]
        st.caption(f"Insight: puncak rata-rata pada {DOW[int(peak['local_dow'])]} jam {int(peak['local_hour']):02d}:00 "
                   f"({peak['mean']:.2f} per station-hour). Penyebut = jumlah station-hour tercakup (coverage), bukan hanya jam bernilai nonzero.")

    c5, c6 = st.columns([1, 1])
    with c5:
        st.subheader("Kohort batas wilayah")
        ch = cached("cohorts")
        st.dataframe(ch.rename(columns={"cohort": "Kohort", "trips": "Perjalanan"}), hide_index=True, use_container_width=True, height=300)
        st.caption("Perjalanan dengan tepat satu ujung di JC dihitung untuk target sisi JC dan dilaporkan terpisah; "
                   "‘unknown’ = stasiun yang scope-nya tidak dapat dibuktikan. Arsip JC- hanya memuat perjalanan yang tercatat di arsip tsb.")
    with c6:
        st.subheader("Pola NMF (blok referensi)")
        pat, edges = cached("nmf")
        if pat.empty:
            st.info("Belum ada pola NMF.")
        else:
            kk = int(pat["k"].min())
            p = pat[pat["k"] == kk]
            comp = st.selectbox("Komponen", sorted(p["component"].unique()), format_func=lambda c: f"pattern_{c + 1}")
            w = p[p["component"] == comp].sort_values("hour_of_week")["weight"].to_numpy().reshape(7, 24)
            fn = px.imshow(w, x=list(range(24)), y=[DOW[d] for d in range(1, 8)], color_continuous_scale="Blues", aspect="auto",
                           labels=dict(x="Jam lokal", y="Hari", color="bobot W"), height=260)
            fn.update_layout(title=f"Bobot waktu pattern_{comp + 1} (K={kk}; label netral)", margin=dict(t=40))
            st.plotly_chart(fn, use_container_width=True)
            e = edges[(edges["k"] == kk) & (edges["component"] == comp)].head(8)
            e["pasangan"] = e["origin_name"].fillna(e["origin_id"]) + " → " + e["destination_name"].fillna(e["destination_id"])
            st.dataframe(e[["rank", "pasangan", "weight"]], hide_index=True, use_container_width=True)

            top_n = st.slider("Jumlah pasangan di peta", 5, 30, 15, key="nmf_top_n")
            et = edges[(edges["k"] == kk) & (edges["component"] == comp)].head(top_n).dropna(
                subset=["o_lat", "o_lon", "d_lat", "d_lon"])
            if et.empty:
                st.info("Tidak ada pasangan dengan koordinat untuk ditampilkan di peta.")
            else:
                wmax = float(et["weight"].max()) or 1.0
                fm = go.Figure()
                for r in et.itertuples():
                    fm.add_trace(go.Scattermapbox(
                        lon=[r.o_lon, r.d_lon], lat=[r.o_lat, r.d_lat], mode="lines",
                        line=dict(width=1 + 7 * float(r.weight) / wmax, color="rgba(31,119,180,0.55)"),
                        hoverinfo="text", showlegend=False,
                        text=f"#{r.rank}: {r.origin_name} → {r.destination_name} (bobot {r.weight:.3f})"))
                pts = pd.concat([et[["origin_name", "o_lat", "o_lon"]].set_axis(["name", "lat", "lon"], axis=1),
                                 et[["destination_name", "d_lat", "d_lon"]].set_axis(["name", "lat", "lon"], axis=1)]
                                ).drop_duplicates(subset=["lat", "lon"])
                fm.add_trace(go.Scattermapbox(lon=pts["lon"], lat=pts["lat"], mode="markers", marker=dict(size=7, color="#d62728"),
                                              hoverinfo="text", text=pts["name"].fillna("stasiun"), showlegend=False))
                fm.update_layout(mapbox=dict(style=basemap, zoom=12.2,
                                             center=dict(lat=float(pts["lat"].mean()), lon=float(pts["lon"].mean()))),
                                 title=f"Pasangan asal→tujuan teratas pattern_{comp + 1} (K={kk})",
                                 margin=dict(l=0, r=0, t=40, b=0), height=420)
                st.plotly_chart(fm, use_container_width=True)
                st.caption("Garis = pasangan asal→tujuan dengan bobot H tertinggi untuk komponen ini; makin tebal makin besar bobot. "
                           "Bobot ini komponen NMF dari trip referensi Jan–Mar 2025, bukan jumlah trip. Stasiun yang dibuka "
                           "setelah periode referensi tidak punya pasangan dan tidak muncul.")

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
    tgt = st.radio("Target", ["departures", "arrivals"], horizontal=True, key="t3",
                   format_func=lambda x: "Keberangkatan" if x == "departures" else "Kedatangan")
    allm = mt[(mt["target"] == tgt) & (mt["slice"] == "all")]
    tbl = allm.pivot_table(index="model_name", columns=["split", "metric"], values="value")
    tbl.columns = [f"{s} {m.upper()}" for s, m in tbl.columns]
    st.dataframe(tbl.round(4).astype(object).where(tbl.notna(), "—"), use_container_width=True)
    if VARIANT == "f3":
        st.caption("Walk-forward bulanan: untuk tiap bulan uji m (Okt 2025 … Sep 2026) setiap kandidat di-fit pada semua bulan < m "
                   "lalu memprediksi bulan m; MAE/RMSE di atas adalah gabungan 12 bulan. MEAN_ACTUAL vs MEAN_PRED menunjukkan bias. "
                   "Kandidat: f1_reference_baseline (profil historis f1), seasonal_naive_lag (rata-rata bulan m-4..m-2), "
                   "gbt_f2recipe (fitur f1 + cuaca), gbt_f3core (lag + umur stasiun + jumlah stasiun + musim), "
                   "gbt_f3wx (+ cuaca), gbt_f3wxhol (+ cuaca + hari libur). Aturan pilih: MAE gabungan terendah.")
    else:
        fams = ("RF/GBT × {f1-kontrol, +libur, +cuaca, +cuaca+libur}" if VARIANT == "f2" else "RF, RF+NMF, GBT, GBT+NMF")
        st.caption(f"Semua kandidat dinilai di validation; hanya baseline dan kandidat terbaik per keluarga ({fams}) "
                   "yang di-refit dan diuji pada test. '—' = tidak diuji pada test (sesuai protokol, bukan data hilang).")
    if VARIANT == "f2":
        st.caption("Nama kandidat f2: base = fitur f1 (kontrol), base_hol = + hari libur, base_wx = + cuaca, base_wxhol = + keduanya.")
    eval_name = "walk-forward" if VARIANT == "f3" else "test"
    test_mae = allm[(allm["split"] == EVAL_SPLIT) & (allm["metric"] == "mae")].sort_values("value")
    fbm = px.bar(test_mae, x="model_name", y="value", color="model_name", color_discrete_map={m: model_color(m) for m in test_mae["model_name"]}, height=320,
                 labels={"value": "MAE (perjalanan per station-hour)", "model_name": "model"})
    fbm.update_layout(title=f"MAE {eval_name} per model — {tgt}", showlegend=False, margin=dict(t=40))
    st.plotly_chart(fbm, use_container_width=True)
    best = test_mae.iloc[0]
    base = test_mae[test_mae["model_name"] == BASELINE]
    if len(base):
        st.caption(f"Insight: MAE {eval_name} terendah {best['model_name']} = {best['value']:.3f}; baseline profil referensi = "
                   f"{base['value'].iloc[0]:.3f} (selisih {best['value'] - base['value'].iloc[0]:+.3f}).")

    if VARIANT == "f3":
        pf = mt[(mt["target"] == tgt) & (mt["split"] == "walkforward") & mt["slice"].str.startswith("fold=") & (mt["metric"] == "mae")].copy()
        if not pf.empty:
            pf["bulan"] = pf["slice"].str.slice(5)
            ff = go.Figure()
            for mname, g in pf.sort_values("bulan").groupby("model_name"):
                ff.add_trace(go.Scatter(x=g["bulan"], y=g["value"], mode="lines+markers", name=mname, line=dict(color=model_color(mname))))
            months = sorted(pf["bulan"].unique())
            post = [i for i, b in enumerate(months) if "2026-04" <= b <= "2026-09"]
            if post:   # category axis: shade by position so the band covers whole months
                ff.add_vrect(x0=post[0] - 0.5, x1=post[-1] + 0.5, fillcolor="#999999", opacity=0.12, line_width=0,
                             annotation_text="post-hoc (bulan test f1)", annotation_position="top left")
            ff.update_layout(title=f"MAE per bulan uji (fold walk-forward) — {tgt}", xaxis_title="bulan uji", yaxis_title="MAE",
                             xaxis=dict(type="category", categoryorder="array", categoryarray=months), height=360, margin=dict(t=40))
            st.plotly_chart(ff, use_container_width=True)
            st.caption("Tiap titik = MAE satu bulan yang diprediksi oleh model yang hanya melihat bulan-bulan sebelumnya. "
                       "Lonjakan Des 2025: jaringan baru bertambah dari 53 ke 77 stasiun (Agu–Des 2025) dan musim dingin.")

    models = sorted(allm["model_name"].unique())
    default_pick = ((BASELINE, "gbt_f2recipe") if VARIANT == "f3" else ("baseline",))
    pick = st.multiselect("Model pada grafik", models, default=[m for m in models if m in default_pick or m.startswith("gbt_base")])
    ds3 = cached("dim_station")
    st_pick = st.selectbox("Stasiun (opsional)", ["(agregat semua stasiun)"] + sorted(ds3["canonical_station_id"]), key="s3",
                           format_func=lambda s: s if s.startswith("(") else f"{dict(zip(ds3['canonical_station_id'], ds3['station_name'])).get(s, s)} ({s})")
    ser = cached("test_series", tgt, pick or [BASELINE], None if st_pick.startswith("(") else st_pick)
    if ser.empty:
        st.info(f"Tidak ada prediksi {eval_name} untuk pilihan ini.")
    else:
        ser["t"] = pd.to_datetime(ser["hour_start_utc"], utc=True).dt.tz_convert(TZ)
        fl = go.Figure()
        act = ser.drop_duplicates("hour_start_utc")
        fl.add_trace(go.Scatter(x=act["t"], y=act["actual"], name="aktual", line=dict(color="#222222", width=2)))
        for mname, g in ser.groupby("model_name"):
            fl.add_trace(go.Scatter(x=g["t"], y=g["prediction"], name=mname, line=dict(color=model_color(mname), dash="dot")))
        daily = (ser["granularity"] == "station_day").any()
        unit = "perjalanan per hari lokal" if daily else "perjalanan per jam"
        fl.update_layout(title=f"Aktual vs prediksi pada periode {eval_name} — {tgt} ({'jumlah semua stasiun' if st_pick.startswith('(') else st_pick})",
                         xaxis_title=f"{'Tanggal' if daily else 'Jam'} ({TZ})", yaxis_title=unit, height=380, margin=dict(t=40))
        if daily:
            st.caption("Mode besar: per stasiun disajikan sebagai jumlah harian (prediksi per jam lengkap tersimpan di HDFS "
                       + ("gold/predictions_walkforward_f3)." if VARIANT == "f3" else "gold/predictions_test)."))
        st.plotly_chart(fl, use_container_width=True)
        st.caption("Aktual = perjalanan tercatat dari data historis (bukan GBFS). Jam dengan label tidak lengkap (mis. ekor arsip) tidak dievaluasi.")

    st.subheader({"f2": "Ablation cuaca/hari libur", "f3": "Ablation fitur f3"}.get(VARIANT, "Ablation NMF")
                 + " & perbandingan model (paired day bootstrap, CI 95%)")
    bt = mt[(mt["target"] == tgt) & (mt["slice"] == "paired_day_bootstrap")].pivot_table(index=["model_name", "n"], columns="metric", values="value").reset_index()
    if not bt.empty:
        bt = bt.rename(columns={"model_name": "perbandingan (A − B)", "n": "hari", "mae_diff": "selisih MAE", "ci95_low": "CI low", "ci95_high": "CI high"})
        st.dataframe(bt.round(4), hide_index=True, use_container_width=True)
        st.caption("Selisih MAE negatif = A lebih baik. CI yang mencakup 0 berarti tidak ada bukti perbedaan pada sampel ini.")
    sl = mt[(mt["target"] == tgt) & (mt["split"] == EVAL_SPLIT) & mt["slice"].str.contains("=") & (mt["metric"] == "mae")]
    if not sl.empty:
        st.subheader("MAE per irisan (slice)")
        st.dataframe(sl.pivot_table(index="slice", columns="model_name", values="value").round(3), use_container_width=True)
