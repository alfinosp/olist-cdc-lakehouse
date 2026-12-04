-- customer_unique_id identifies a person across orders, so Gold carries only its
-- keyed hash (see plugins/olist_pii.py). Same person, same customer_key.
select
    customer_id,
    pseudonymize(customer_unique_id) as customer_key,
    customer_zip_code_prefix,
    customer_city,
    customer_state
from {{ ref('stg_customers') }}
