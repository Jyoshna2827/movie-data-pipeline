-- queries.sql : analytical questions (SQLite dialect)
-- Run with:  sqlite3 movies.db < queries.sql   (or open in DB Browser for SQLite)



-- ---------------------------------------------------------------------------
-- Q1. Which movie has the highest average rating?
-- Many movies have a single 5.0 rating, so ties are likely: show ALL movies
-- sharing the top average, most-rated first.
-- ---------------------------------------------------------------------------
WITH movie_avg AS (
    SELECT m.movie_id, m.title, m.release_year,
           ROUND(AVG(r.rating), 2) AS avg_rating,
           COUNT(*)                AS num_ratings
    FROM movies m
    JOIN ratings r ON r.movie_id = m.movie_id
    GROUP BY m.movie_id
)
SELECT title, release_year, avg_rating, num_ratings
FROM movie_avg
WHERE avg_rating = (SELECT MAX(avg_rating) FROM movie_avg)
ORDER BY num_ratings DESC;

-- Q1b. More meaningful version: only movies with at least 50 ratings.
-- (Change the threshold to suit the data, use a small number for tiny samples.)
SELECT m.title, m.release_year,
       ROUND(AVG(r.rating), 2) AS avg_rating,
       COUNT(*)                AS num_ratings
FROM movies m
JOIN ratings r ON r.movie_id = m.movie_id
GROUP BY m.movie_id
HAVING COUNT(*) >= 50
ORDER BY avg_rating DESC, num_ratings DESC
LIMIT 1;

-- ---------------------------------------------------------------------------
-- Q2. Top 5 genres by average rating
-- Average over every rating given to any movie in that genre.
-- ---------------------------------------------------------------------------
SELECT g.name                  AS genre,
       ROUND(AVG(r.rating), 3) AS avg_rating,
       COUNT(*)                AS num_ratings
FROM genres g
JOIN movie_genres mg ON mg.genre_id = g.genre_id
JOIN ratings r       ON r.movie_id  = mg.movie_id
GROUP BY g.genre_id
ORDER BY avg_rating DESC
LIMIT 5;

-- ---------------------------------------------------------------------------
-- Q3. Director with the most movies (ties included)
-- Needs OMDb enrichment, so only movies found in OMDb are counted.
-- ---------------------------------------------------------------------------
WITH director_counts AS (
    SELECT d.name, COUNT(*) AS movie_count
    FROM directors d
    JOIN movie_directors md ON md.director_id = d.director_id
    GROUP BY d.director_id
)
SELECT name, movie_count
FROM director_counts
WHERE movie_count = (SELECT MAX(movie_count) FROM director_counts)
ORDER BY name;

-- ---------------------------------------------------------------------------
-- Q4. Average rating of movies released each year
-- ---------------------------------------------------------------------------
SELECT m.release_year,
       ROUND(AVG(r.rating), 3)  AS avg_rating,
       COUNT(DISTINCT m.movie_id) AS num_movies,
       COUNT(*)                 AS num_ratings
FROM movies m
JOIN ratings r ON r.movie_id = m.movie_id
WHERE m.release_year IS NOT NULL
GROUP BY m.release_year
ORDER BY m.release_year;
