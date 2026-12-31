# Sample data

A fixed snapshot for a clean rebuild: 1 January to 22 December 2026, Greek local time.

| Files | Content | Source |
|---|---|---|
| `greece_prices_2026-12-22.csv` | Hourly day-ahead prices, 8,496 rows | Ember, CC BY 4.0. Cut to Greece and 2026 |
| `grid_2026_h1.json`, `grid_2026_h2.json` | Hourly wind, solar and demand | Energy-Charts (Fraunhofer ISE), CC BY 4.0 |
| `weather_2026-01` to `weather_2026-12` | Forecasts made 48 hours before each hour, for eight places | Open-Meteo, CC BY 4.0 |
| `expected.json` | The numbers a rebuild should give, and the SQL behind each one | This project |

Expected result: 357 calendar days checked, **348 passed**, 9 left out. The habit plan averages €108,247.82 a day and loses money on 8 days.

| Table | Rows |
|---|---|
| `battery_bronze.prices_raw`, `grid_raw`, `weather_raw` | 8,496, 2 and 12 (grid and weather hold one row per file) |
| `battery_silver.prices`, `grid`, `weather_forecast` | 8,496, 8,567 and 8,688 |
| `battery_silver.day_checks` | 357 |
| `battery_gold.market_hours`, `battery_days` | 8,352 and 348 |

The write-up says 351 of 364 days. That run, on 31 December, used newer files than this snapshot.
