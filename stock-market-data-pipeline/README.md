# Stock Market Data Pipeline

Incremental ELT pipeline on Databricks that loads daily prices for 10 US stocks from
Alpha Vantage into a Delta Lake medallion architecture.

```mermaid
flowchart LR
  API[Alpha Vantage API] --> V[Raw JSON in a volume]
  V -->|Auto Loader| B[(Bronze)]
  B -->|quality checks + MERGE| S[(Silver)]
  B -->|failed rows| Q[(Quarantine)]
  S --> G[(Gold: fact + dimensions)]
  G --> D[SQL dashboard]
```

## Tables

| Layer | Table | One row per |
|---|---|---|
| Bronze | `bronze_daily_raw`, `bronze_overview_raw` | API response, unchanged |
| Silver | `silver_daily_price` | symbol and trading day |
| Silver | `silver_quarantine` | rejected row, with the rules it failed |
| Silver | `dim_company` (SCD Type 2) | version of a company's details |
| Gold | `fact_daily_price`, `dim_date` | symbol and trading day; date |
| Ops | `pipeline_audit`, `etl_watermark` | task run; source |

## Design decisions

- **Raw payload kept as text in Bronze:** new or renamed API fields are never lost, and Silver can be rebuilt.
- **MERGE on `(symbol, trade_date)`:** re-runs add no duplicates, and a newer fetch corrects older prices.
- **Watermark saved after a successful load:** a failed run is picked up again next time.
- **Quarantine, not silent drops:** bad rows can be inspected.
- **Skip files already landed:** retries do not waste the 25 requests per day.
- **Gold fully rebuilt:** the data is small. At larger scale I would update only the affected symbols and dates.

## Limitations

- The free API returns only the latest 100 trading days; history grows from the first run.
- Replay (`reprocess_from`) rereads Bronze. It cannot fetch prices older than the API returns.
- SCD2 history starts at the first load.
- Prices are not adjusted for splits or dividends.

## Setup (Databricks Free Edition)

1. Get a new API key from Alpha Vantage.
2. In Databricks, add this repository as a Git folder.
3. In a temporary notebook, store the key, then delete that notebook:
   ```python
   from databricks.sdk import WorkspaceClient
   w = WorkspaceClient()
   w.secrets.create_scope(scope="stock")
   w.secrets.put_secret(scope="stock", key="alpha_vantage_key", string_value="YOUR_KEY")
   ```
4. Run `notebooks/00_setup.py`, then `01` to `04` in order. Ingestion takes about 5 minutes the first time.
5. Schedule it: `databricks bundle deploy -t prod --var="alert_email=you@example.com"` (the `dev` target pauses schedules), or create a Job in the UI with the same tasks.
6. Build a dashboard from `sql/dashboard_queries.sql`.

Free Edition allows outbound internet only to trusted domains. If step 4 cannot reach
`alphavantage.co`, the ingestion step will need to run outside Databricks and upload its files to the volume.

## Tests

```bash
pip install -r requirements-dev.txt
pytest -q                 # all tests (downloads the Delta jar)
SKIP_DELTA=1 pytest -q    # API and transformation tests only
```
