WITH
  sales AS (
    SELECT
        sales_id,
        product_sk,
        customer_sk,
        unit_price,
        payment_method,
        quantity,
        CAST(unit_price AS DOUBLE) * CAST(quantity AS DOUBLE) AS total_amount
    FROM
      {{ ref('bronze_sales') }}
  ),

  products AS (
    SELECT
        product_sk,
        category
    FROM
        {{ ref('bronze_product') }}
  ),
    customers AS (
        SELECT
            customer_sk,
            gender
        FROM
        {{ ref('bronze_customers') }}
    ),

    joined_query AS (

    SELECT
        sales.sales_id,
        sales.unit_price,
        sales.payment_method,
        products.category,
        sales.total_amount,
        customers.gender
    FROM
        sales
    LEFT JOIN
        products ON sales.product_sk = products.product_sk
    LEFT JOIN
        customers ON sales.customer_sk = customers.customer_sk )

SELECT
    category,
    gender,
    COUNT(sales_id) AS total_sales,
    SUM(total_amount) AS total_revenue
FROM
    joined_query
GROUP BY
    category,
    gender
ORDER BY
    total_sales DESC    