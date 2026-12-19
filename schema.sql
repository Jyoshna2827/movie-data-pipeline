-- schema.sql : SQLite schema for the movie analytics pipeline
-- Safe to run repeatedly (IF NOT EXISTS everywhere).
--
-- Relationships
--   movies  1 --- N ratings
--   movies  N --- N genres     (via movie_genres)
--   movies  N --- N directors  (via movie_directors)

PRAGMA foreign_keys = ON;

-- One row per movie. CSV columns + OMDb enrichment columns.
CREATE TABLE IF NOT EXISTS movies (
    movie_id         INTEGER PRIMARY KEY,           -- MovieLens movieId
    title            TEXT    NOT NULL,              -- title without the "(1995)" suffix
    release_year     INTEGER,                       -- parsed from the CSV title; NULL if absent
    decade           INTEGER,                       -- engineered feature, e.g. 1990
    imdb_id          TEXT,                          -- from OMDb
    plot             TEXT,                          -- from OMDb
    box_office       INTEGER,                       -- USD, from OMDb; NULL if N/A
    omdb_status      TEXT    NOT NULL DEFAULT 'pending'
                     CHECK (omdb_status IN ('pending', 'found', 'not_found')),
    omdb_fetched_at  TEXT                           -- ISO timestamp of last OMDb lookup
);

-- Genres are split out of the "A|B|C" string (1NF), one row per genre.
CREATE TABLE IF NOT EXISTS genres (
    genre_id INTEGER PRIMARY KEY AUTOINCREMENT,
    name     TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS movie_genres (
    movie_id INTEGER NOT NULL REFERENCES movies(movie_id) ON DELETE CASCADE,
    genre_id INTEGER NOT NULL REFERENCES genres(genre_id) ON DELETE CASCADE,
    PRIMARY KEY (movie_id, genre_id)
);

-- A movie can have several directors ("Lana Wachowski, Lilly Wachowski").
CREATE TABLE IF NOT EXISTS directors (
    director_id INTEGER PRIMARY KEY AUTOINCREMENT,
    name        TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS movie_directors (
    movie_id    INTEGER NOT NULL REFERENCES movies(movie_id) ON DELETE CASCADE,
    director_id INTEGER NOT NULL REFERENCES directors(director_id) ON DELETE CASCADE,
    PRIMARY KEY (movie_id, director_id)
);

-- One rating per (user, movie). The composite PK makes re-loading idempotent.
CREATE TABLE IF NOT EXISTS ratings (
    user_id  INTEGER NOT NULL,
    movie_id INTEGER NOT NULL REFERENCES movies(movie_id) ON DELETE CASCADE,
    rating   REAL    NOT NULL CHECK (rating BETWEEN 0.5 AND 5.0),
    rated_at TEXT    NOT NULL,                      -- ISO 8601 UTC, converted from unix timestamp
    PRIMARY KEY (user_id, movie_id)
);

-- Indexes for the analytical queries (joins / group-bys)
CREATE INDEX IF NOT EXISTS idx_ratings_movie        ON ratings(movie_id);
CREATE INDEX IF NOT EXISTS idx_movies_year          ON movies(release_year);
CREATE INDEX IF NOT EXISTS idx_movie_genres_genre   ON movie_genres(genre_id);
CREATE INDEX IF NOT EXISTS idx_movie_directors_dir  ON movie_directors(director_id);
CREATE INDEX IF NOT EXISTS idx_movies_status        ON movies(omdb_status);
