select
    product_id,
    product_name,
    product_category as category,
    -- Brand is the first word of the product name, as in the transaction pipeline
    split_part(product_name, ' ', 1) as brand,
    product_price as list_price
from {{ source('raw', 'products') }}
