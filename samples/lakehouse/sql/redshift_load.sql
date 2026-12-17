-- Load the curated aggregate into Redshift and build the KPI table
COPY mart_rs.daily_sales
FROM 's3://acme-curated/sales_agg/'
IAM_ROLE 'arn:aws:iam::123456789012:role/redshift-loader'
FORMAT AS PARQUET;

INSERT INTO reporting.sales_kpis
WITH by_region AS (
    SELECT region, SUM(revenue) AS revenue FROM mart_rs.daily_sales GROUP BY region
)
SELECT r.region, r.revenue, d.manager
FROM by_region r
JOIN dim.region_managers d ON d.region = r.region;