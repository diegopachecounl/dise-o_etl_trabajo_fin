
  create view "db_warehouse"."public_staging"."stg_users__dbt_tmp"
    
    
  as (
    

WITH raw_data AS (
    SELECT * FROM "db_warehouse"."prod"."raw_users"
)

SELECT
    -- Enmascaramiento de user_id (mostrando solo primeros 2 dígitos)
    substring(user_id::text from 1 for 2) || '****' as user_id_masked,
    -- Enmascaramiento de nombres (Primera letra + asteriscos)
    substring(first_name from 1 for 1) || '*****' as first_name_masked,
    substring(last_name from 1 for 1) || '*****' as last_name_masked,
    email,
    ip_address,
    country,
    registration_date::date as registration_date,
    processed_at
FROM raw_data
  );