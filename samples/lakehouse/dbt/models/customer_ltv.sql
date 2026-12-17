{{ config(materialized='table') }}

select
    c.id as customer_id,
    sum(o.total) as lifetime_value
from {{ ref('stg_orders') }} o
join {{ source('raw_db', 'customers') }} c on c.id = o.customer_id
group by 1