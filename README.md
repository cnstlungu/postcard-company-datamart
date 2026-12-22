# Postcard Company Datamart

This project is a learning-by-doing data model build with `dbt-core` for an imaginary company selling postcards.

The company sells both directly but also through resellers in the majority of European countries.

This model is used by my other projects:
- [Portable Data Stack with Mage](https://github.com/cnstlungu/portable-data-stack-mage)
- [Portable Data Stack with SQLMesh](https://github.com/cnstlungu/portable-data-stack-sqlmesh)
- [Portable Data Stack with Dagster](https://github.com/cnstlungu/portable-data-stack-dagster)
- [Portable Data Stack with Airflow](https://github.com/cnstlungu/portable-data-stack-airflow)
- [Postcard Company Dataform](https://github.com/cnstlungu/postcard-company-dataform)

The dbt catalogue - every model and column with its description, tests and
lineage - is published from `main` at
[cnstlungu.com/postcard-company-datamart](https://cnstlungu.com/postcard-company-datamart/).

# Data model

![Data Model](resources/data_model.png) 


## Layers

- `raw` unrefined input data
- `staging` staging area
- `core` curated data

## Dimensions
- dim_channel
- dim_customer
- dim_date
- dim_geography
- dim_product
- dim_sales_agent

## Facts
- fact_sales


# Getting started

The data is generated as parquet files by `generator/generate.py`, whose channels, cities, and resellers constants may be adjusted as per needs.


## Setting up the project

1. Copy `.env.example` to `.env`. It holds the dbt profiles directory and
   the paths to the database file (`shared/db/datamart.duckdb`, created
   automatically by DuckDB on first run) and the parquet inputs,
   all relative to the repository root - so run the commands below from there.

2. Create a Python virtual environment and install the packages (Python 3.10 or newer)

`uv venv .venv && uv pip install -r requirements-ci.txt`

3. Generate the data

`uv run --env-file .env python generator/generate.py`

`uv run --env-file .env` reads `.env` for that one command. Appending it to
`.venv/bin/activate` also works, but it appends again on every re-run and
never unsets, so the variables outlive the shell that needed them.

The generated data will be under `shared/parquet`.

The generator is seeded, so the same inputs always produce the same dataset.
Four environment variables control it:

| Variable | Default | Effect |
|---|---|---|
| `SEED` | `42` | Seeds both `random` and `Faker`. Change it for a different but still repeatable dataset. |
| `N_TRANSACTIONS` | `100000` | Number of direct-sale transactions. Each reseller feed adds a further 100,000 rows. |
| `DATA_WINDOW_MONTHS` | `24` | Sales are spread over this many months, ending on `DATA_END_DATE`. |
| `DATA_END_DATE` | today | Last day sales can fall on, as an ISO date. Defaults to today so the data is never stale; pin it to reproduce an earlier dataset exactly. |

`SEED` alone does not make a run reproducible **across days**, because the date
window moves with the calendar. To regenerate a dataset byte for byte, pin both:

```bash
SEED=42 DATA_END_DATE=2026-09-13 uv run --env-file .env python generator/generate.py
```

For a quick run:

`SEED=42 N_TRANSACTIONS=20000 uv run --env-file .env python generator/generate.py`

The window also has to stay inside `dim_date`, whose range is declared once as
the `calendar_start` / `calendar_end` vars in
[`postcard_company/dbt_project.yml`](postcard_company/dbt_project.yml) and
mirrored by `CALENDAR_START` / `CALENDAR_END` in the generator. Sales outside
that calendar would produce `fact_sales` rows whose `bought_date_key` joins to
nothing, so the generator refuses to run and names the setting to change. To
model a longer history, widen the calendar in both places — CI checks that they
agree, and a `relationships` test on `bought_date_key` catches any breach that
reaches the warehouse.

After changing the generator, check it with:

```bash
uv run python generator/checks.py
```


## Running the dbt model

Every command below is prefixed with `uv run --env-file .env`, which supplies
`DUCKDB_FILE_PATH` and `INPUT_FILES_PATH` for that command only.

1. Run `dbt deps` to install dependencies

`uv run --env-file .env dbt deps --project-dir postcard_company`

2. Run `dbt seed` to import the seed (static) data

`uv run --env-file .env dbt seed --project-dir postcard_company`

3. Run `dbt compile` to compile the project

`uv run --env-file .env dbt compile --project-dir postcard_company`

4. Run `dbt run` to run the models

`uv run --env-file .env dbt run --project-dir postcard_company`

5. Run `dbt test` to run the tests

`uv run --env-file .env dbt test --project-dir postcard_company`

6. Check how recently the source files were generated

`uv run --env-file .env dbt source freshness --project-dir postcard_company`

The three sales feeds declare a freshness window in
[`postcard_company/models/sources.yml`](postcard_company/models/sources.yml):
they warn at two days and fail at seven, measured from the most recent sale in
the file. A dataset nobody has regenerated shows up there rather than as a
dashboard that quietly stopped moving.


## Upgrading an existing warehouse

The models under `staging/` and `core/` are incremental, so they keep rows that
are already there. That is fine while transaction IDs are stable, but any change
that **renumbers** them — upgrading across a generator change, or regenerating
with a different `N_TRANSACTIONS` — leaves the old rows in place alongside the
new ones. The symptoms are inflated row counts, dimension keys in `fact_sales`
that no longer resolve, and a failing uniqueness test.

`dbt run` on its own will not repair this: the incremental filter only adds. Full
refresh the two reseller models and everything downstream of them:

```bash
uv run --env-file .env dbt run --full-refresh --project-dir postcard_company \
  --select staging_reseller_type1_sales+ staging_reseller_type2_sales+
```

The `+` matters — it pulls in `staging_transactions` and `fact_sales`, which are
built from those models. Refreshing the reseller models alone leaves `fact_sales`
holding rows keyed on the old IDs.

`staging_transactions_main` is not in that set: direct-sale IDs are assigned
before the reseller feeds, so they do not move when the reseller numbering does.

Then confirm:

```bash
uv run --env-file .env dbt test --project-dir postcard_company
```

CI exercises this path on every run, so the command above is kept honest.


## What the portable data stacks build from here

The four `portable-data-stack-*` repos above do not copy anything from this
repository. They build three images straight from it, by git URL, at the tag
their `DATAMART_REF` points to:

| Directory | Image | Role in the stack |
|---|---|---|
| [`generator/`](generator/Dockerfile) | Python | Runs `generate.py` once and writes the parquet inputs. |
| [`postcard_company/`](postcard_company/Dockerfile) | busybox | Copies this dbt project into the stack's bind-mounted `dbt/postcard_company`, where the orchestrator runs it. The copy runs only when the pinned project changes, so edits made there survive a restart. |
| [`superset/`](superset/Dockerfile) | Apache Superset | Serves the dashboard in `superset/assets/dashboard.zip` over the warehouse. |

So the dashboard ships with the model it charts: a change to a core model and
the matching dashboard re-export go out in the same tag. Nothing reaches a stack
until a new tag is cut and its `DATAMART_REF` default is bumped.

Superset's `duckdb` pin in [`superset/requirements.txt`](superset/requirements.txt)
has to be at least as new as the `duckdb` each stack's pipeline image writes the
warehouse with. A newer duckdb opens every older file, but an older one cannot
open a file a newer one created: no 1.x reader opens a DuckDB 2.0 file. So Superset
moves first, and each stack's pipeline follows when its tool allows. Today
SQLMesh and Mage write with 1.5, and Airflow and Dagster with 2.0. The dbt CI
builds the model with both the oldest writer's duckdb (`requirements-ci.txt`) and
Superset's, and reads both results back with Superset's.

The [Stack images](.github/workflows/stack-images.yml) workflow builds all three
on every pull request.
