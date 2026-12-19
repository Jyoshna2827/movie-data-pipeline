# Movie Data Pipeline (MovieLens + OMDb → SQLite)

A small ETL pipeline for a movie analytics startup. It reads the MovieLens "small"
dataset (`movies.csv`, `ratings.csv`), enriches every movie with details from the
OMDb API (director, plot, box office, IMDb id), cleans and transforms the data, loads
it into a relational SQLite database, and answers four analytical questions in SQL.

## Project structure

```
|-- etl.py            # Extract → Transform → Load pipeline
|-- schema.sql        # CREATE TABLE statements (database design)
|-- queries.sql       # Answers to the 4 analytical questions
|-- requirements.txt  # pandas, requests
|-- README.md
```

## Setup and how to run

**Prerequisites:** Python 3.9+ (SQLite is built into Python, no database server needed).

1. Download the MovieLens small dataset from https://grouplens.org/datasets/movielens/latest/
   (`ml-latest-small.zip`) and unzip it so that `ml-latest-small/movies.csv` and
   `ml-latest-small/ratings.csv` exist next to `etl.py`.
2. Get a free API key from http://www.omdbapi.com/apikey.aspx
3. Install dependencies and run:

```bash
pip install -r requirements.txt

# Windows PowerShell:  $env:OMDB_API_KEY="your_key_here"

python etl.py --data-dir ml-latest-small --db movies.db
```

4. Run the analysis queries (either of these):

```bash
sqlite3 movies.db < queries.sql
```
or open `movies.db` in [DB Browser for SQLite](https://sqlitebrowser.org/) and paste in `queries.sql`.

### Useful options

| Option | Purpose |
|---|---|
| `--skip-api` | Load the CSVs only, with no OMDb calls |
| `--max-api-calls N` | Cap OMDb HTTP requests for this run (e.g. `900` for the free daily quota) |
| `--retry-not-found` | Re-try movies OMDb could not find earlier |
| `--api-key KEY` | Pass the key on the command line instead of the env var |

**Important – OMDb free-tier limit:** a free key allows about **1,000 requests/day**, while
the dataset has ~9,700 movies. The pipeline is therefore *resumable*: it enriches the
**most-rated movies first**, saves progress after every movie, stops cleanly when the
limit is hit, and simply continues where it left off the next time you run it.
Director-based results (Q3) only cover movies enriched so far.

## Solution overview

1. **Extract**: read the two CSVs with pandas; call OMDb for each movie using the
   cleaned title plus release year.
2. **Transform**
   - Parse `release_year` out of titles like `Toy Story (1995)` and store the clean title.
   - Feature engineering: `decade` column (e.g. 1990) and genres split from
     `Adventure|Animation` into separate rows.
   - Ratings: drop null / out-of-range (outside 0.5–5.0) / duplicate rows and ratings
     for unknown movies; convert Unix timestamps to ISO-8601 UTC datetimes.
   - OMDb: `"$373,554,033"` → integer, `"N/A"` → `NULL`, `"A, B"` directors → separate rows.
3. **Load**: write to SQLite with upserts inside transactions.

## Data model

```
movies ─┬─< ratings            (1 movie : many ratings)
        ├─< movie_genres >─ genres        (many-to-many)
        └─< movie_directors >─ directors  (many-to-many)
```

- **movies**: one row per movie (CSV fields + OMDb fields + `omdb_status`).
- **genres / movie_genres**: genres are a many-to-many relationship, so they are
  normalised instead of stored as a `|`-separated string. This makes "average rating
  per genre" a simple join.
- **directors / movie_directors**: some films have several directors, so this is also
  many-to-many. That makes "director with the most movies" correct.
- **ratings**: composite primary key `(user_id, movie_id)`; indexes on the join/group columns.

## Design choices and assumptions

- **SQLite**: zero setup, and a single file is easy for a reviewer to run. The SQL is
  standard enough to port to PostgreSQL/MySQL with minor changes.
- **Idempotency**: movies and ratings use `INSERT … ON CONFLICT DO UPDATE`; link tables
  and lookup tables use `INSERT OR IGNORE`. Re-running never duplicates rows, and CSV
  re-loads never overwrite OMDb enrichment. I tested this by running the pipeline twice
  and confirming the row counts were identical.
- **Not-found handling**: movies are looked up by `title + year` first, then by `title`
  alone. If OMDb still has no match, the movie is kept (it still has ratings) and marked
  `omdb_status = 'not_found'` with `NULL` OMDb fields. It is not retried unless
  `--retry-not-found` is used. Network failures are different: the movie stays `pending`
  and is retried on the next run.
- **Title normalisation**: MovieLens writes `Matrix, The (1999)`. The pipeline converts
  this to `The Matrix` and strips alternate-language titles before querying OMDb.
- **Assumptions**: ratings must be between 0.5 and 5.0; "movies in this dataset" for the
  director question means movies successfully matched in OMDb; the first matching
  OMDb result is accepted without fuzzy matching.
- **Ties**: Q1 and Q3 return *all* rows tied for first place. Q1b adds a "minimum 50
  ratings" version, because a movie with a single 5-star rating is not a reliable winner.

## Challenges and how I handled them

- **Titles don't match OMDb:** solved with title normalisation, year-qualified search,
  a title-only fallback, and an explicit `not_found` status.
- **API quota (≈1,000/day vs ~9,700 movies):** solved with resumable enrichment,
  most-rated-first ordering, retries with exponential backoff, and graceful stopping on
  the daily-limit error.
- **Idempotent loading without destroying enriched data:** solved by upserting only the
  CSV-owned columns, plus primary keys on every table.
- **Multi-valued fields (genres, directors):** solved by normalising into link tables.
- **numpy integers stored as BLOBs:** pandas integers must be converted to plain Python
  ints before inserting into SQLite, otherwise the values are stored as binary.

## Possible improvements / scaling to production

- Replace SQLite with PostgreSQL (or a warehouse such as Snowflake/BigQuery) and load
  ratings with bulk `COPY`.
- Use the `links.csv` file (IMDb ids) to query OMDb by id, which is far more accurate
  than title search; add fuzzy matching for the remaining misses.
- Call the API concurrently with a rate limiter and cache raw API responses in object storage.
- Orchestrate with Airflow/Dagster/Prefect with scheduling, alerting and retries.
- Add unit tests (title parsing, box-office parsing), data-quality checks
  (Great Expectations) and CI.
- Containerise with Docker and keep secrets in a secrets manager.
- Move to incremental loads (only new ratings) for large datasets.

## Execution Results

The pipeline was successfully executed using the `--skip-api` option.

- Movies loaded: 9,742
- Ratings loaded: 100,836
- Unique genres: 19
- Directors: 494

The pipeline was executed twice to verify idempotency.
Record counts remained unchanged across both executions.

All four analytical SQL queries were executed successfully.
