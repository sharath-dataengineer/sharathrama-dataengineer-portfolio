-- Skew handling via salting before aggregation
-- Problem: user_id power-law causes single reducer

WITH salted AS (
  SELECT
    user_id,
    CAST(FLOOR(RAND() * 10) AS INT) AS salt,
    revenue
  FROM gold.transactions
  WHERE dt = '2024-06-01'
),
partial_agg AS (
  SELECT user_id, salt, SUM(revenue) AS partial_revenue
  FROM salted
  GROUP BY user_id, salt
)
SELECT user_id, SUM(partial_revenue) AS total_revenue
FROM partial_agg
GROUP BY user_id;

-- Alternative: isolate top-N hot keys to side pipeline
-- See topics/skew-handling/README.md
