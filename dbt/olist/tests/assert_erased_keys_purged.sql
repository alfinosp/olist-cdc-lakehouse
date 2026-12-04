-- Every key in bronze/_erasure_log is gone from Silver and from the SCD2 snapshot,
-- up to its erased_through (ADR 0005). Passes trivially before the first erasure.
-- depends_on: {{ ref('slv_customers') }}
-- depends_on: {{ ref('slv_sellers') }}
-- depends_on: {{ ref('slv_products') }}
-- depends_on: {{ ref('slv_product_category_name_translation') }}
-- depends_on: {{ ref('slv_orders') }}
-- depends_on: {{ ref('slv_order_items') }}
-- depends_on: {{ ref('slv_order_payments') }}
-- depends_on: {{ ref('slv_order_reviews') }}
-- depends_on: {{ ref('snap_orders') }}
{% set silver = ['customers', 'sellers', 'products', 'product_category_name_translation',
                 'orders', 'order_items', 'order_payments', 'order_reviews'] %}

{% if erasure_log_exists() %}
    {% for t in silver %}
select '{{ t }}' as source_table, s._pk
from {{ ref('slv_' ~ t) }} as s
join ({{ erased_keys(t) }}) as e
  on e._pk = s._pk and s._source_ts <= e.erased_through
union all
    {% endfor %}
select 'snap_orders', s.order_id
from {{ ref('snap_orders') }} as s
join ({{ erased_keys('orders') }}) as e
  on e._pk = s.order_id and s.dbt_valid_from <= e.erased_through
{% else %}
select null as source_table, null as _pk where false
{% endif %}
