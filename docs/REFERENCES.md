# F1 Strategy Lab: References and Data Sources

## 1. Data sources

All data is public. F1 Strategy Lab is an unofficial student project and is not associated with Formula 1, the
FIA or any team; F1 and related marks are trademarks of Formula One Licensing B.V.

| Source | What we use | Seasons | Access |
|---|---|---|---|
| **TracingInsights archives** (`github.com/TracingInsights/<season>`) | Laps, tyre compounds and stints, weather, race control messages, track status, car telemetry and position data, circuit corners. The archives are extracts of F1 live timing made with FastF1. | 2018–2026 | Raw files from `https://raw.githubusercontent.com/TracingInsights`, no authentication. Default timing source. |
| **F1 live timing via FastF1** | The same data, loaded directly. | 2018–2026 | Optional. Used only when `F1_USERNAME` / `F1_PASSWORD` are set as environment variables. Also provides the season calendar (`fastf1.get_event_schedule`). |
| **Jolpica-F1 API** (successor of the Ergast API) | Official classification and results, sprint results, qualifying, pit stops, circuits, drivers, constructors; fallback season calendar. | 2018–2026 | `https://api.jolpi.ca/ergast/f1`, rate limited to about 3 requests per second by our client. |
| **OpenF1 API** | Stints, pit stops, weather, race control and sessions, used to cross-check the timing data. | 2023–2026 | `https://api.openf1.org/v1`, free tier, rate limited to under 30 requests per minute. |
| **FIA regulations** | Background for the regulation eras and assumptions: maximum race fuel (105 kg in 2018, 110 kg from 2019), the 2022 ground-effect rules and the 2026 power-unit and chassis rules. | – | FIA Formula 1 Technical and Sporting Regulations, published at `https://www.fia.com` |

The data in this submission was last refreshed on 9 December 2026. The pipeline is incremental: re-running it
adds race weekends that have finished since.

## 2. Software and platforms

| Library / platform | Role in the project | Link |
|---|---|---|
| Apache Spark (PySpark) ≥ 3.5 | Distributed processing for all pipeline layers; Spark ML for the lap-time model | https://spark.apache.org |
| Delta Lake (`delta-spark` ≥ 3.2) | ACID table storage, partition overwrite | https://delta.io |
| delta-rs (`deltalake` ≥ 0.18) | Reading Delta tables in the app without Spark | https://github.com/delta-io/delta-rs |
| FastF1 ≥ 3.4 | F1 live timing client, calendar | https://github.com/theOehrly/Fast-F1 |
| pandas, NumPy, PyArrow | Per-race computation inside Spark UDFs, Monte Carlo simulator | https://pandas.pydata.org · https://numpy.org · https://arrow.apache.org |
| Requests | HTTP client for Jolpica, OpenF1 and TracingInsights | https://requests.readthedocs.io |
| PyYAML | Configuration profiles | https://pyyaml.org |
| Matplotlib | Figures in `reports/` | https://matplotlib.org |
| Streamlit | Web application | https://streamlit.io |
| Plotly | Interactive charts in the app | https://plotly.com/python |
| Databricks SQL Connector, Databricks SDK | App access to Unity Catalog through a SQL warehouse | https://github.com/databricks/databricks-sql-python · https://github.com/databricks/databricks-sdk-py |
| pytest | Unit tests | https://pytest.org |
| Databricks Free Edition | Serverless compute, Unity Catalog, Workflows (orchestration), Apps (hosting) | https://docs.databricks.com |
| Canva | Presentation slides | https://www.canva.com |

Exact version ranges are in [`pyproject.toml`](../pyproject.toml) (pipeline) and
[`requirements.txt`](../requirements.txt) (app).

## 3. Methods

* **Medallion architecture** (bronze / silver / gold): Databricks, *What is the medallion lakehouse architecture?*,
  https://docs.databricks.com/aws/en/lakehouse/medallion
* **Delta Lake:** Armbrust, M. et al. (2020). Delta Lake: High-Performance ACID Table Storage over Cloud Object
  Stores. *Proceedings of the VLDB Endowment*, 13(12), 3411–3424.
* **Apache Spark:** Zaharia, M. et al. (2016). Apache Spark: A Unified Engine for Big Data Processing.
  *Communications of the ACM*, 59(11), 56–65.
* **Gradient-boosted trees** (lap-time model): Friedman, J. H. (2001). Greedy Function Approximation: A Gradient
  Boosting Machine. *Annals of Statistics*, 29(5), 1189–1232.
* **Difference-in-differences** (2026 and 2022 regulation effects): Angrist, J. D. & Pischke, J.-S. (2009).
  *Mostly Harmless Econometrics*, ch. 5. Princeton University Press.
* **Bootstrap confidence intervals:** Efron, B. & Tibshirani, R. J. (1993). *An Introduction to the Bootstrap*.
  Chapman & Hall.
* **Empirical Bayes shrinkage** (safety-car rates per circuit): Casella, G. (1985). An Introduction to Empirical
  Bayes Data Analysis. *The American Statistician*, 39(2), 83–87.
* **Monte Carlo simulation** of race strategy: standard practice; our simulator is written from scratch in NumPy
  (`src/f1lab/strategy/simulator.py`).

## 4. Project documents

* [Project proposal](../proposal_roalda.pdf)
* [README](../README.md): setup, run instructions, results
* [Executive summary](EXECUTIVE_SUMMARY.md) · [Technical architecture](ARCHITECTURE.md) ·
  [Analysis report](ANALYSIS_REPORT.md) · [Data product guide](PRODUCT_GUIDE.md)
* [Generated pipeline report](../reports/REPORT.md) and [figures](../reports/figures/)
* [App deployment](APP_DEPLOY.md) and [demo script](DEMO.md) (in Ukrainian)
