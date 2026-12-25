-- Create one dashboard tile per query.

-- 1. Latest day's gainers and losers
SELECT f.symbol, c.company_name, f.trade_date, f.close,
       ROUND(f.daily_return * 100, 2) AS return_pct
FROM workspace.stock.fact_daily_price f
LEFT JOIN workspace.stock.dim_company c USING (company_sk)
QUALIFY f.trade_date = MAX(f.trade_date) OVER ()
ORDER BY return_pct DESC;

-- 2. Price against moving averages
SELECT symbol, trade_date, close, moving_avg_7, moving_avg_30
FROM workspace.stock.fact_daily_price
ORDER BY symbol, trade_date;

-- 3. Monthly return and rank
WITH monthly AS (
  SELECT symbol, date_trunc('MONTH', trade_date) AS month,
         max_by(close, trade_date) AS month_close
  FROM workspace.stock.fact_daily_price
  GROUP BY ALL
),
returns AS (
  SELECT *, month_close / LAG(month_close) OVER (PARTITION BY symbol ORDER BY month) - 1 AS monthly_return
  FROM monthly
)
SELECT *, RANK() OVER (PARTITION BY month ORDER BY monthly_return DESC) AS rank_in_month
FROM returns
WHERE monthly_return IS NOT NULL;

-- 4. Average volatility by sector
SELECT c.sector, ROUND(AVG(f.volatility_20) * 100, 2) AS avg_volatility_pct
FROM workspace.stock.fact_daily_price f
JOIN workspace.stock.dim_company c USING (company_sk)
GROUP BY c.sector;

-- 5. Pipeline health
SELECT * FROM workspace.stock.pipeline_audit ORDER BY logged_at DESC LIMIT 50;
