# Where to find each rubric item

The rubric comes from the capstone instructions. Section numbers refer to `battery-desk-write-up.pdf`.

| Rubric item | Write-up | Evidence |
|---|---|---|
| Pipeline map covers ingestion, bronze, silver, gold, governance and scheduling, in order | Section 1, diagram | `evidence/6a-job-six-tasks.png` |
| Each stage has a specific, correct Databricks feature | Section 2, one row per stage | `pipeline/` notebooks 01 to 05, `07_job_settings.py` |
| Each choice has a short, accurate reason | Section 2, last column | |
| Governance names a catalog, a schema and a grant on gold | Section 3: `workspace`, `battery_gold`, `SELECT` for the app only | `evidence/8-grants-on-gold.png`, `evidence/9-lineage.png` |
| A concrete data quality check between silver and gold | Section 3: 24 hours, price range, no missing values, 90% gate | `evidence/7-quality-check.png` |
| Task dependencies and trigger type | Section 4: six tasks, file arrival | `evidence/6a-job-six-tasks.png`, `evidence/6b-job-timeline-30-december.png`, `evidence/6c-job-file-arrival-runs.png` |
| Three measurable 30-day learning goals and a certification with a reason | Section 5 | |
| Clear, 1 to 2 pages, design-only parts labelled | Two pages. Only section 5 is a plan | |

Also included: 21 of 21 Genie numbers right and 21 of 21 explanations without problems (`evidence/2d-genie-test-two-scores-1-january.csv`; `2a` to `2c` are earlier runs, with the gaps they showed), a rebuild on Databricks (`evidence/11-rebuild-on-databricks.png`), all gold tables switched in one transaction (`evidence/12-gold-switch.png`), an email after a failed download (`evidence/13-email-after-failed-download.png`), data freshness in the app (`evidence/10-data-coverage-and-freshness.png`), and a captioned walkthrough (`battery-desk-demo-in-pictures.pdf`).
