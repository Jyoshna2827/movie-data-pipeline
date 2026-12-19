#!/usr/bin/env python3
"""
etl.py - Simple movie data pipeline.

Extract : MovieLens movies.csv + ratings.csv, and movie details from the OMDb API
Transform: clean types/missing values, parse year/decade/genres, parse OMDb fields
Load    : SQLite database (schema in schema.sql)

The script is idempotent: every write is an upsert / INSERT OR IGNORE, so running
it repeatedly never creates duplicates. OMDb lookups are resumable: movies already
looked up are skipped, so you can stop and re-run (important because the free
OMDb key allows only ~1,000 requests per day).

Usage:
    export OMDB_API_KEY=your_key
    python etl.py --data-dir ./ml-latest-small --db movies.db
    python etl.py --skip-api                   # load CSVs only
    python etl.py --max-api-calls 500          # cap API usage for this run
"""
import argparse
import logging
import os
import re
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests

OMDB_URL = os.environ.get("OMDB_BASE_URL", "https://www.omdbapi.com/")
SCHEMA_PATH = Path(__file__).with_name("schema.sql")
log = logging.getLogger("etl")


# --------------------------------------------------------------------------- #
# Small helpers
# --------------------------------------------------------------------------- #
def none_if_nan(value):
    """Convert pandas NA/NaN to None (SQL NULL) and numpy ints to plain Python ints.
    (sqlite3 would otherwise store numpy integers as binary blobs.)"""
    return None if pd.isna(value) else int(value)


def extract_year(title: str):
    """'Toy Story (1995)' -> 1995, or None if the title has no year."""
    match = re.search(r"\((\d{4})\)\s*$", title)
    return int(match.group(1)) if match else None


def strip_year(title: str) -> str:
    """'Toy Story (1995)' -> 'Toy Story'."""
    return re.sub(r"\s*\(\d{4}\)\s*$", "", title).strip()


def api_search_title(title: str) -> str:
    """
    Turn a MovieLens title into something OMDb understands.
      'City of Lost Children, The (Cite des enfants perdus, La)' -> 'The City of Lost Children'
    1. drop trailing alternate-title parentheses
    2. move a trailing ', The' / ', A' / ', An' back to the front
    """
    title = re.sub(r"(\s*\([^)]*\))+\s*$", "", title).strip()
    match = re.match(r"^(.*),\s+(The|A|An)$", title)
    if match:
        title = f"{match.group(2)} {match.group(1)}"
    return title


def parse_box_office(value):
    """'$1,234,567' -> 1234567 ; 'N/A' / missing -> None."""
    if not value or value == "N/A":
        return None
    digits = re.sub(r"[^\d]", "", value)
    return int(digits) if digits else None


def parse_directors(value):
    """'Lana Wachowski, Lilly Wachowski' -> ['Lana Wachowski', 'Lilly Wachowski']."""
    if not value or value == "N/A":
        return []
    names = [re.sub(r"\s*\(.*?\)", "", n).strip() for n in value.split(",")]
    return [n for n in dict.fromkeys(names) if n]  # de-duplicate, keep order


# --------------------------------------------------------------------------- #
# OMDb client
# --------------------------------------------------------------------------- #
class OmdbError(Exception):
    """Base class for errors that should stop the enrichment step."""


class DailyLimitReached(OmdbError):
    pass


class InvalidApiKey(OmdbError):
    pass


class BudgetExhausted(OmdbError):
    pass


class OmdbClient:
    """Thin wrapper around the OMDb API with retries, limits and fallbacks."""

    def __init__(self, api_key, max_calls=None, delay=0.1):
        self.api_key = api_key
        self.max_calls = max_calls
        self.delay = delay
        self.calls = 0
        self.session = requests.Session()

    def _get(self, title, year):
        """One API call. Returns parsed JSON dict, or None after repeated network errors."""
        if self.max_calls is not None and self.calls >= self.max_calls:
            raise BudgetExhausted()
        params = {"apikey": self.api_key, "t": title}
        if year:
            params["y"] = year
        for attempt in range(3):
            try:
                self.calls += 1
                resp = self.session.get(OMDB_URL, params=params, timeout=10)
                data = resp.json()  # OMDb returns JSON even for 401 errors
                time.sleep(self.delay)
            except (requests.RequestException, ValueError) as exc:
                log.warning("API error for %r (attempt %d/3): %s", title, attempt + 1, exc)
                time.sleep(2 ** attempt)  # exponential backoff
                continue
            error = str(data.get("Error", ""))
            if "limit" in error.lower():
                raise DailyLimitReached(error)
            if "invalid api key" in error.lower() or "no api key" in error.lower():
                raise InvalidApiKey(error)
            return data
        return None

    def lookup(self, title, year):
        """
        Find a movie. Strategy: title+year first (most precise), then title only.
        Returns (status, data) with status in {'found', 'not_found', 'error'}.
        'error' = transient problem; the movie stays 'pending' and is retried next run.
        """
        attempts = [(title, year), (title, None)] if year else [(title, None)]
        for t, y in attempts:
            data = self._get(t, y)
            if data is None:
                return "error", None
            if data.get("Response") == "True":
                return "found", data
        return "not_found", None


# --------------------------------------------------------------------------- #
# Extract + Transform (CSV)
# --------------------------------------------------------------------------- #
def read_movies(path: Path) -> pd.DataFrame:
    df = pd.read_csv(path, dtype={"movieId": "Int64", "title": "string", "genres": "string"})
    before = len(df)
    df = df.dropna(subset=["movieId", "title"]).drop_duplicates(subset="movieId")
    df["title_raw"] = df["title"].str.strip()
    df["release_year"] = df["title_raw"].map(extract_year).astype("Int64")
    df["title"] = df["title_raw"].map(strip_year)
    df["decade"] = ((df["release_year"] // 10) * 10).astype("Int64")  # feature engineering
    df["genres"] = df["genres"].fillna("(no genres listed)")
    log.info("movies.csv: %d rows read, %d kept after cleaning", before, len(df))
    return df


def read_ratings(path: Path, valid_movie_ids) -> pd.DataFrame:
    df = pd.read_csv(path)
    before = len(df)
    df = df.dropna(subset=["userId", "movieId", "rating", "timestamp"])
    df = df[df["rating"].between(0.5, 5.0)]
    df = df[df["movieId"].isin(valid_movie_ids)]               # keep FK valid
    df = df.drop_duplicates(subset=["userId", "movieId"], keep="last")
    df["rated_at"] = pd.to_datetime(df["timestamp"], unit="s", utc=True).dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    log.info("ratings.csv: %d rows read, %d kept after cleaning", before, len(df))
    return df


# --------------------------------------------------------------------------- #
# Load
# --------------------------------------------------------------------------- #
def init_db(conn: sqlite3.Connection):
    conn.execute("PRAGMA foreign_keys = ON")
    conn.executescript(SCHEMA_PATH.read_text())


def load_csv_data(conn, movies: pd.DataFrame, ratings: pd.DataFrame):
    with conn:  # single transaction
        # Movies: upsert only CSV-owned columns so OMDb enrichment is never overwritten.
        conn.executemany(
            """INSERT INTO movies (movie_id, title, release_year, decade)
               VALUES (?, ?, ?, ?)
               ON CONFLICT(movie_id) DO UPDATE SET
                   title = excluded.title,
                   release_year = excluded.release_year,
                   decade = excluded.decade""",
            [
                (int(r.movieId), r.title, none_if_nan(r.release_year), none_if_nan(r.decade))
                for r in movies.itertuples()
            ],
        )

        # Genres: split "A|B|C"; "(no genres listed)" means no genre rows.
        pairs = set()
        for r in movies.itertuples():
            for g in r.genres.split("|"):
                g = g.strip()
                if g and g != "(no genres listed)":
                    pairs.add((int(r.movieId), g))
        conn.executemany(
            "INSERT OR IGNORE INTO genres (name) VALUES (?)", [(g,) for g in {g for _, g in pairs}]
        )
        genre_ids = dict(conn.execute("SELECT name, genre_id FROM genres"))
        conn.executemany(
            "INSERT OR IGNORE INTO movie_genres (movie_id, genre_id) VALUES (?, ?)",
            [(m, genre_ids[g]) for m, g in pairs],
        )

        # Ratings
        conn.executemany(
            """INSERT INTO ratings (user_id, movie_id, rating, rated_at)
               VALUES (?, ?, ?, ?)
               ON CONFLICT(user_id, movie_id) DO UPDATE SET
                   rating = excluded.rating, rated_at = excluded.rated_at""",
            [
                (int(r.userId), int(r.movieId), float(r.rating), r.rated_at)
                for r in ratings.itertuples()
            ],
        )
    log.info("Loaded %d movies, %d genre links, %d ratings", len(movies), len(pairs), len(ratings))


def save_omdb_result(conn, movie_id, status, data):
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    with conn:
        if status == "found":
            imdb_id = data.get("imdbID")
            plot = data.get("Plot") if data.get("Plot") != "N/A" else None
            conn.execute(
                """UPDATE movies SET imdb_id = ?, plot = ?, box_office = ?,
                          omdb_status = 'found', omdb_fetched_at = ? WHERE movie_id = ?""",
                (imdb_id, plot, parse_box_office(data.get("BoxOffice")), now, movie_id),
            )
            for name in parse_directors(data.get("Director")):
                conn.execute("INSERT OR IGNORE INTO directors (name) VALUES (?)", (name,))
                director_id = conn.execute(
                    "SELECT director_id FROM directors WHERE name = ?", (name,)
                ).fetchone()[0]
                conn.execute(
                    "INSERT OR IGNORE INTO movie_directors (movie_id, director_id) VALUES (?, ?)",
                    (movie_id, director_id),
                )
        else:  # not_found
            conn.execute(
                "UPDATE movies SET omdb_status = 'not_found', omdb_fetched_at = ? WHERE movie_id = ?",
                (now, movie_id),
            )


def enrich_from_omdb(conn, client: OmdbClient, retry_not_found=False):
    """Look up every 'pending' movie, most-rated movies first (best value per API call)."""
    statuses = "('pending', 'not_found')" if retry_not_found else "('pending')"
    todo = conn.execute(
        f"""SELECT m.movie_id, m.title, m.release_year
            FROM movies m LEFT JOIN ratings r ON r.movie_id = m.movie_id
            WHERE m.omdb_status IN {statuses}
            GROUP BY m.movie_id
            ORDER BY COUNT(r.rating) DESC, m.movie_id"""
    ).fetchall()
    log.info("%d movies need OMDb lookup", len(todo))

    counts = {"found": 0, "not_found": 0, "error": 0}
    try:
        for i, (movie_id, title, year) in enumerate(todo, 1):
            status, data = client.lookup(api_search_title(title), year)
            counts[status] += 1
            if status != "error":
                save_omdb_result(conn, movie_id, status, data)
            if i % 100 == 0:
                log.info("  progress %d/%d  %s  (API calls used: %d)", i, len(todo), counts, client.calls)
    except DailyLimitReached:
        log.warning("OMDb daily request limit reached. Progress is saved; re-run tomorrow.")
    except BudgetExhausted:
        log.warning("Reached --max-api-calls (%d). Progress is saved; re-run to continue.", client.max_calls)
    except InvalidApiKey:
        log.error("OMDb rejected the API key. Check OMDB_API_KEY / --api-key.")
    log.info("OMDb results this run: %s (API calls: %d)", counts, client.calls)


def print_summary(conn):
    q = lambda sql: conn.execute(sql).fetchone()[0]
    log.info(
        "DB summary: movies=%d ratings=%d genres=%d directors=%d | OMDb found=%d not_found=%d pending=%d",
        q("SELECT COUNT(*) FROM movies"), q("SELECT COUNT(*) FROM ratings"),
        q("SELECT COUNT(*) FROM genres"), q("SELECT COUNT(*) FROM directors"),
        q("SELECT COUNT(*) FROM movies WHERE omdb_status='found'"),
        q("SELECT COUNT(*) FROM movies WHERE omdb_status='not_found'"),
        q("SELECT COUNT(*) FROM movies WHERE omdb_status='pending'"),
    )


# --------------------------------------------------------------------------- #
def main():
    p = argparse.ArgumentParser(description="MovieLens + OMDb ETL pipeline")
    p.add_argument("--data-dir", default="ml-latest-small", help="folder with movies.csv and ratings.csv")
    p.add_argument("--db", default="movies.db", help="SQLite database file")
    p.add_argument("--api-key", default=os.environ.get("OMDB_API_KEY"), help="OMDb key (or env OMDB_API_KEY)")
    p.add_argument("--max-api-calls", type=int, default=None, help="cap on OMDb HTTP requests for this run")
    p.add_argument("--skip-api", action="store_true", help="load CSVs only, no OMDb calls")
    p.add_argument("--retry-not-found", action="store_true", help="re-try movies previously not found")
    args = p.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    data_dir = Path(args.data_dir)

    movies = read_movies(data_dir / "movies.csv")
    ratings = read_ratings(data_dir / "ratings.csv", set(movies["movieId"].astype(int)))

    conn = sqlite3.connect(args.db)
    try:
        init_db(conn)
        load_csv_data(conn, movies, ratings)
        if args.skip_api:
            log.info("--skip-api set: skipping OMDb enrichment")
        elif not args.api_key:
            log.warning("No OMDb API key provided: skipping enrichment (set OMDB_API_KEY)")
        else:
            enrich_from_omdb(conn, OmdbClient(args.api_key, args.max_api_calls), args.retry_not_found)
        print_summary(conn)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
