# Key findings — for the report and slides

Ten findings, most important first. Each has its headline number and the chart to show (all charts are in
`reports/figures/`). Numbers come from the notebook outputs and `reports/findings.json`. Data: 2015–2025, 588
stations, 22.4 M station-hours, PM2.5 in µg/m³. India's annual limit (NAAQS) is 40.

| # | Finding | Key number(s) | Chart |
|---|---|---|---|
| 1 | **Delhi has the worst long-run air of all ranked cities, and the Indo-Gangetic Plain dominates the ranking.** All of the top 15 are in the Indo-Gangetic Plain or Delhi NCR. Bengaluru is the cleanest focus city. | Delhi **111** (≈ 2.8× the limit), #1 of **133** cities with ≥ 5 years of data; Ghaziabad 107, Gurugram 106; Bengaluru 34 (#103); cleanest Aizawl 14 | `fig1_city_ranking.png` |
| 2 | **Air is slowly getting better in most cities.** | **101 of 133** cities have a falling trend; Lucknow −7.4, Delhi −3.3 µg/m³ per year | `05_rq1_trend.png` |
| 3 | **Winter nights and mornings are the worst time; monsoon afternoons are the best.** At night the boundary layer (the mixed air near the ground) drops and traps smoke; rain washes particles out. | Delhi November mornings **261** vs August afternoons **31** (8×). Spearman correlation with daily PM2.5: rain −0.59, humidity −0.50, wind −0.39 | `fig2_hour_month_heatmap.png`, `05_rq4_weather_bins.png` |
| 4 | **Diwali adds a sharp but short spike.** | Median jump **+67 %** (1,375 city-years; +92 % in focus cities); back to normal within 7 days in **71 %** of cases; highest peak Faridabad 2021, 554 | `fig3_diwali.png` |
| 5 | **The 2020 lockdown showed how much comes from traffic and industry.** Compared with the same dates in 2018–19. | Median city: PM2.5 **−47 %**, PM10 −53 %, NO2 **−48 %**, but O3 only −15 % (ozone rises when less NO destroys it) | `fig4_lockdown.png` |
| 6 | **Stubble burning matters for Delhi, but it is one source among many.** | Fire–PM2.5 correlation rises from 0.16 to **0.30** at a 3-day lag; fires fell ~80 % (20,460 in 2021 → 4,139 in 2025) while Delhi's burning-season PM2.5 stayed near **190** | `fig5_stubble.png` |
| 7 | **Noise is over the legal limit almost everywhere.** | Monthly means above the CPCB limit in **60–93 %** of station-months; residential and silence zones 9–17 dB over | `05_rq6_noise.png` |
| 8 | **Bengaluru: best time to be outside is mid-afternoon.** | Best **14:00–17:00**, worst **20:00–23:00**; cleanest station Hombegowda Nagar, dirtiest RVCE-Mailasandra (12 stations) | `fig6_bengaluru.png` |
| 9 | **Next-day PM2.5 is hard to beat "tomorrow = today".** A Random Forest wins, but only modestly. Trained on ≤ 2022, tested on 2023–25. | RF MAE **13.57** vs baseline 14.29 (**−5 %**), RMSE −8 %, R² 0.85; GBT did not beat the baseline on MAE | `07_prediction.png` |
| 10 | **Spark's advantages are memory and pruning, not raw speed on a laptop.** | pandas faster at all sizes on 3 columns (22.4 M rows: 9.3 s vs 24.8 s); whole 53-column table: pandas **out of memory**, Spark **29.9 s**; one month from partitioned Parquet **1.0 s** vs 14.8 s from CSV | `08_benchmark.png` |

**Also worth a slide:** K-Means splits the 541 stations into 3 types: cleaner (mostly southern / coastal, 187),
moderate urban background (150), and high-PM winter smog (mostly Indo-Gangetic, 204). Silhouette 0.27. Chart:
`06_cluster_profiles.png`, `06_clusters_map.png`.

**Caveats to state with the numbers:**
- **Ranking rule.** Only cities with ≥ 5 years of data are ranked, so a city is never ranked on two or three unusual
  years. This leaves out 157 short-record cities, some of them very polluted (e.g. Byrnihat, 128, data only 2023–25).
- **Medians across cities.** The Diwali and lockdown changes are medians across cities, so single odd stations do
  not drive them.
