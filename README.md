# MarketCheck Stellantis Demand Extractor

This repository collects a current-state view of US new-vehicle demand and
incentives using the [MarketCheck Cars API](https://docs.marketcheck.com/docs/get-started/api/introduction).
The configured comparison set contains 17 nameplates: three Stellantis
nameplates plus 14 Ford, Chevrolet, GMC, Toyota, Honda, Hyundai, and Land Rover
comparators.

The extractor is intentionally small and uses only the Python standard
library. It can run against MarketCheck's sandbox (sample data) or production
(live data).

## Data source and exact APIs

The client uses these MarketCheck endpoints:

| Purpose | Method and endpoint | Parameters used |
| --- | --- | --- |
| Active inventory, price/MSRP observations, and engine facets | `GET /v2/search/car/active` ([docs](https://docs.marketcheck.com/docs/api/cars/inventory/inventory-search)) | `country=us`, `car_type=new`, `make`, `model`; plus `dedup=true`, `rows=0`, `stats=price,msrp` for metrics, or `facets=engine&#124;0&#124;100` for powertrain grouping |
| Market Days Supply (MDS) and recent sales | `GET /v2/mds/car` ([docs](https://docs.marketcheck.com/docs/api/cars/market-insights/market-days-supply)) | The same US/new/make/model filters, plus `debug=true` |
| Current OEM cash, APR, and lease offers | `GET /v2/search/car/incentive/oem` ([docs](https://docs.marketcheck.com/docs/api/cars/incentives/incentive-search-api)) | `country=us`, `make`, `model`, paginated with `rows=10` and `start` |

The API key is passed only in the request query string. It is excluded from
request hashes, logs, and cache filenames.

## Scope and sample sizes

The configured scope is in [`config/targets.json`](config/targets.json):

- 17 configured nameplates, each resolved against active inventory when a
  matching make/model alias is available.
- One nameplate-metrics row per configured nameplate: 17 rows in
  `current_nameplate_metrics.csv`.
- Powertrain cuts for Ram 1500, Jeep Grand Cherokee, and Jeep Wrangler. Up to
  four engine groups are retained per nameplate, so this output has at most 12
  rows and may have fewer when the API returns fewer groups.
- Incentives are variable-length. The extractor reads up to 10 pages per
  nameplate, with 10 API rows per page, then de-duplicates offers and reports
  the number of MSAs and states associated with each offer.

There is no single fixed observation count for a run. The following counts are
returned by MarketCheck for each nameplate and are written to the output:

- `active_inventory`: active inventory count from the MDS response, falling
  back to the active-search `num_found` when unavailable.
- `sold_last_45_days`: vehicles sold during the MDS endpoint's trailing
  45-day window.
- `active_sample_count`, `price_sample_count`, and `msrp_sample_count`: the
  active-search inventory count and the number of observations used by the
  `stats=price,msrp` aggregates. These are emitted for both overall and
  powertrain rows; no low-sample flag columns are included in those CSVs.

Rows with fewer than 30 active, price, or MSRP observations are marked with a
quality flag. The 30-observation thresholds are quality checks, not filters:
low-sample rows remain in the CSV so missing or thin coverage is visible.

## Calculations

- `mds_days` is MarketCheck's Market Days Supply value.
- `implied_daily_sales = active_inventory / mds_days`.
- `implied_monthly_sales = implied_daily_sales * 30`.
- `implied_discount_pct = (average_msrp - average_listing_price) / average_msrp * 100`.

The MDS and sales figures describe the recent 45-day sales window; they are
not a forecast or a manufacturer-reported retail-sales series. Sandbox results
are suitable for testing the pipeline only and should not be interpreted as
live market measurements.

## Outputs

The CLI writes:

- `current_nameplate_metrics.csv` — one current inventory/demand row for each
  of the 18 configured nameplates.
- `current_powertrain_metrics.csv` — engine-family cuts for the three enabled
  Stellantis nameplates.
- `current_manufacturer_incentives.csv` — compact, de-duplicated OEM offer
  rows with MSA/state coverage.
- `collection_manifest.json` — environment, resolved make/model mappings,
  network-call count, quota information, and output row counts.

Raw API responses are cached under `.cache/marketcheck/`; request metadata is
written to `logs/marketcheck_requests.jsonl`. These paths are gitignored and
should not be committed or shared because cached responses may contain API
payloads.

## Run

Copy [`.env.example`](.env.example) to `.env` and add a key from the
[MarketCheck developer portal](https://developers.marketcheck.com/), or export
the variables in your shell. The real `.env` file is gitignored.

```sh
cp .env.example .env
# edit .env and set MARKETCHECK_API_KEY
python3 marketcheck_demand.py --dry-run
python3 marketcheck_demand.py
```

The default environment is the MarketCheck sandbox at
`https://api.sandbox.marketcheck.com`, which accepts keys beginning with
`mc_test_` and uses sample data. For live collection, set
`MARKETCHECK_ENV=production` and use a production key beginning with
`mc_live_`; the code rejects a sandbox key on the production environment.

Useful overrides:

```sh
python3 marketcheck_demand.py \
  --config config/targets.json \
  --output output \
  --cache-dir .cache/marketcheck \
  --log logs/marketcheck_requests.jsonl \
  --max-calls 400
```

The default monthly call budget is 400, with a 100-call reserve. Cached
requests do not consume network calls. The client rate-limits requests,
retries transient failures, stops safely when the configured budget/reserve is
reached, and never writes the API key to logs or cache keys.

## Tests

```sh
python3 -m unittest discover -s tests -v
```
