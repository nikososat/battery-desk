# Battery Desk

What would Greece's biggest battery have earned in 2026? Battery Desk answers that with real Greek power prices, a tested pipeline and Genie: ask a question in plain English, or try one plan on every day of the year. As an extra, the trader simulation lets you bid for tomorrow before anyone knows the prices, and compete with a robot. A simulation, not financial advice.

![Genie answers in the app, with the plan, the total and the 12 months compared](docs/evidence/2-genie-best-month.png)

**[See the app in nine pictures](docs/battery-desk-demo-in-pictures.pdf)** · [95-second demo video](docs/battery-desk-demo.mp4), recorded before Genie's instructions were improved · **[Read the two-page write-up](docs/battery-desk-write-up.pdf)**

Built on Databricks Free Edition as the capstone of the Databricks Christmas Challenge, December 2026. The [two-page write-up](docs/battery-desk-write-up.pdf) explains the design, and [docs/evidence](docs/evidence) holds the screenshots and the results of the Genie test. [docs/RUBRIC.md](docs/RUBRIC.md) matches each rubric item to its evidence.

- **The daily habit:** buying from 11:00 to 13:59 and selling from 19:00 to 21:59 would have earned about €108,000 a day on average.
- **The weak spot:** on the least sunny tenth of days, that falls to about €37,000.
- **The AI is tested, numbers and words:** on 1 January 2027, Genie got 21 of 21 numbers right against SQL, and the separate check of its explanations found no problems in 21 answers. Earlier runs did have problems, such as calling the 5th percentile "the lowest daily profit". [All four runs](docs/evidence) are in the evidence folder.
- **It can be rebuilt:** on Databricks, a rebuild from the [sample data](sample_data) matched all 14 expected numbers, and a gold update broken on purpose was fully undone ([screenshot](docs/evidence/11-rebuild-on-databricks.png)).

## The trader simulation

![A result in the simulation, against the robot and the best plan](docs/evidence/5-simulation-result.png)

## What the pipeline does

![The six-task job. Energy-Charts was down, and the rest carried on as designed](docs/evidence/6a-job-six-tasks.png)


| Stage | File | What happens | Databricks feature |
|---|---|---|---|
| Ingestion | `01_fetch_grid.py`, `01b_fetch_weather.py` + price upload | Raw files land in a folder | Unity Catalog volume |
| Bronze | `02_bronze.py` | Each new file is loaded once, unchanged | Auto Loader, Delta tables |
| Silver | `03_silver.py` | Typed, de-duplicated, one row per hour | Delta tables |
| Quality check | `03_silver.py` | Only complete, sensible days may pass to gold | `day_checks` table |
| Gold | `04_gold.py`, `release.py` | Hourly market, daily battery profit, risk summary, weather forecast, gas price, coverage and freshness. Built and checked in staging, then switched together | Delta tables, applyInPandas, one transaction over all the tables |
| Governance | `05_governance.py` | Readers can see gold only | Unity Catalog grants |
| Scheduling | the job below | Runs the steps in order when a price file arrives | Lakeflow Jobs |

## Set it up in Databricks Free Edition

1. Download [version 1.1](https://github.com/nikososat/battery-desk/archive/refs/tags/v1.1.zip), a fixed copy of this project. In the Databricks **Workspace**, open your home folder, choose **Import** and select that zip.
2. Open `pipeline/00_setup` and press **Run all**. It creates the folders, copies the gas prices and tells you whether Energy-Charts can be reached.
3. Load the data, in one of two ways:
   - **Sample data, for an exact rebuild:** run `00b_load_sample`. It copies the fixed snapshot in [sample_data](sample_data) to the landing folders. Skip `01` and `01b`.
   - **Current data:** get the price file as described under **Updating the prices** and upload it into `workspace` > `battery_bronze` > `landing` > `prices` in **Catalog**. Open `01_fetch_grid`, type `2026-01-01` in the `start` box and run it, because without a start day it fetches only the last 14 days. Then run `01b_fetch_weather`.
4. Run `02`, `03` and `04` in order. With the sample data, run `08_check_rebuild` next: 348 of 357 days should pass, with an average profit of €108,247.82 a day. All the expected numbers are in [sample_data](sample_data) (direct links: [prices](https://raw.githubusercontent.com/nikososat/battery-desk/main/sample_data/greece_prices_2026-12-22.csv), [expected numbers](https://raw.githubusercontent.com/nikososat/battery-desk/main/sample_data/expected.json)). Run `05_governance` after you create the app.
5. Run `07_job_settings`. It creates or updates the `battery-desk` job: two downloads side by side, then bronze, silver, gold and governance. It has a file-arrival trigger on the prices folder, two retries for each download, and an email if the job fails. If a website is down, you get an email after the last retry, because Databricks counts such a run as a success ([example](docs/evidence/13-email-after-failed-download.png)). The other steps still run on the data already there, and the quality check decides what reaches gold.

## Start the app

Do this after the pipeline has filled the gold tables.

1. In **Compute** > **Apps**, create a custom app called `battery-desk`.
2. Under **App resources**, add your **SQL warehouse** with the permission **Can use**. Keep the key `sql-warehouse`.
3. Deploy it from the `app` folder of the imported project, then open its link.
4. If it says the price data did not load, check that `05_governance` ran, then look at the app's logs.

Free Edition stops an app 24 hours after it starts. Start it again before taking screenshots.

## Connect Genie (optional)

1. Create a Genie Agent called `Battery Desk` with the three `workspace.battery_gold` tables: `market_hours`, `battery_days` and `risk_summary`.
2. In the agent's instructions, add:

   ```
   Unless the question says otherwise, profit means the habit plan (habit_profit_eur). Always say which plan the answer is about.
   Always say whether a profit is a total or a daily average.
   If the question asks which month or day was best or worst, add a column to the query with the number of all months or days compared, and say that number in the answer, for example "of the 12 months compared".
   For any other question, don't say how many days or periods were compared.
   bad_day_profit_eur is the 5th percentile of daily profit with the habit plan. Explain it as: "about 1 day in 20 is even worse". Never call it the lowest or the worst profit.
   A result with one row doesn't mean that the data has only one day, month or period. Never say that it does.
   Example: "With the habit plan, October 2026 had the highest total profit of the 12 months compared."
   ```
3. In the app's settings, add it as a resource with the permission **Can run**. Keep the key `genie-space`.
4. Deploy the app. The home page then shows a question box. Without Genie, remove the last two lines of `app/app.yaml` before you deploy.
5. Run `06_genie_test`. It asks Genie 21 questions, checks the answers with SQL and saves them in `workspace.battery_checks.genie_answers`. It gives two scores:
   - **Numbers:** right only if the value is in a column whose name fits. Otherwise the answer is unclear or wrong.
   - **Explanations:** the words must state the same number, name the plan, not mix up totals and averages, and not call the "bad day" figure the worst day, because it is the 5th percentile. These rules look for known mistakes, so a clean score doesn't prove that every sentence is perfect.

## Test the rebuild beside your own tables

`09_rebuild_test` runs the code of `00_setup`, `00b`, `02`, `03` and `04` on the sample data, in schemas called `rebuild_` instead of `battery_`. It compares the result with `expected.json`. Then it breaks a gold switch on purpose and checks that gold stays complete. Your own tables aren't touched, and it takes about 5 minutes.

## How gold is published

1. `04_gold` builds all eight tables in `battery_staging`, which the app and Genie can't read.
2. It checks that they belong together: the same days in every table, 24 hours for each day, and matching totals. If not, the job stops and gold stays as it was.
3. It replaces the rows of all eight gold tables in one transaction (`BEGIN ATOMIC`). If any part fails, Databricks undoes all of it.

![The gold task on 1 January 2027: checks passed, eight tables switched](docs/evidence/12-gold-switch.png)

The first run turns on [catalog commits](https://docs.databricks.com/aws/en/tables/features/catalog-commits) for the gold tables, because [a transaction over several tables](https://docs.databricks.com/aws/en/transactions/) needs it.

## How a page stays on one release

One of the eight tables, `release_info`, holds the ID of the pipeline run, and it switches together with the others. The app looks at the ID, reads every table, then looks at the ID again. If it changed, a run was published in between, so the app throws the data away and reads it all again. Each page gets everything in one reply (`/snapshot.json`), so its numbers always come from one run (Genie's answers are the exception, see below). The ID is shown under **What the data covers**.

The app checks for a new release every ten minutes, and an open page keeps its release until you reload it. Genie always reads the newest gold tables, so its answer can be newer than an open page. Each answer therefore says which release it used, and offers a reload if the page is older.

## Who can read what

`05_governance` gives the app's own identity `USE CATALOG`, plus `USE SCHEMA` and `SELECT` on `battery_gold`. The broad grant to all account users is removed. Create the app first, or run this notebook again afterwards.

`battery_checks.quality_log` keeps one row for every run of the quality check.

## Quality and freshness are separate

The quality check asks whether each day is right. It gives every calendar day a verdict, even a date with no rows at all. It can't tell whether the data is recent, so gold has two more tables:

- `source_freshness`: the newest complete day of each source, and whether it is out of date. Prices, wind, solar, demand and weather count as out of date after 3 days, and gas after 75.
- `data_coverage`: the first and last day in gold, and how many days were left out.

The home page shows both under **What the data covers**.

![What the data covers, with one source out of date](docs/evidence/10-data-coverage-and-freshness.png)

## Updating the prices

Download the hourly file from [Ember](https://ember-energy.org/data/european-wholesale-electricity-price-data), take `Greece.csv` out of the zip, and rename it with the date, such as `greece_prices_2026-12-27.csv`. The new name matters: overwriting an old file may not start the job.

## Data

- **Prices:** Ember, European wholesale electricity prices, CC BY 4.0. Hourly, from 2015.
- **Demand, wind and solar:** Energy-Charts (Fraunhofer ISE), CC BY 4.0. Hourly.
- **Weather forecasts:** Open-Meteo Previous Runs, CC BY 4.0, free for non-commercial use. The forecast made 48 hours before each hour, so the simulation never shows something a trader could not have known.
- **Gas:** World Bank Commodity Price Data, CC BY 4.0. Monthly averages in `pipeline/gas_monthly.csv`, updated by hand. The page only shows months that were already out on the bidding day.
- **Left out:** power plant outages. No source with clear permission for reuse was found.

## Assumptions

330 MW and 790 MWh, empty at the start of each day, 15% energy loss, no fees or battery wear, and no effect on prices. The habit plan charges from 11:00 to 13:59 and sells from 19:00 to 21:59. The best plan uses hindsight. Clock-change days are left out because they don't have 24 hours. The robot expects tomorrow's prices to match the past week's average for each hour. Trading during the day, balancing services and penalties for missed deliveries are not modelled.

## Tests

`python tests/test_rebuild.py` rebuilds every table from `sample_data` and compares it with `expected.json`. It also tests missing dates, out-of-date sources and the check of Genie's explanation (needs PySpark 4 and pandas).

`python tests/test_genie_checks.py sample_data` checks the 21 answers and the marker, including answers with the right number but the wrong meaning.

`python tests/test_job.py` checks the job settings: retries, order and emails.

`python tests/test_release.py` tries to publish gold tables that don't belong together, and checks that each case is stopped.

`python tests/test_pipeline.py sample_data` checks the table logic, including repeated uploads and bad prices.

`python tests/test_app.py` checks the app with a stand-in for Databricks (needs FastAPI, httpx and the Databricks SDK).

## Contact

Nikolaos Satlas · [nikososat@gmail.com](mailto:nikososat@gmail.com) · [LinkedIn](https://www.linkedin.com/in/nikolaos-satlas/)
