USE ROLE ACCOUNTADMIN;

SET airbyte_role = 'AIRBYTE_ROLE';
SET airbyte_username = 'AIRBYTE_USER';
SET airbyte_warehouse = 'AIRBYTE_WAREHOUSE';
SET airbyte_database = 'SADA_DB';

CREATE DATABASE IF NOT EXISTS identifier($airbyte_database);

CREATE WAREHOUSE IF NOT EXISTS identifier($airbyte_warehouse)
  WAREHOUSE_SIZE = XSMALL
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE;

CREATE ROLE IF NOT EXISTS identifier($airbyte_role);
GRANT ROLE identifier($airbyte_role) TO ROLE SYSADMIN;

CREATE USER IF NOT EXISTS identifier($airbyte_username)
  DEFAULT_ROLE = $airbyte_role
  DEFAULT_WAREHOUSE = $airbyte_warehouse
  RSA_PUBLIC_KEY = 'MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAvo2OYKRPxUqbUWNA6FeZRePCBV5PES3/EviSbPzThK569NAs94yRA3l4DY7TCTbHkDqFZaEH2+X78Vgl/RUrjSvLwISLLZN5n9OnOzCFf1EOBiQojbjEz+fH0WkK2UAmCIbFzclfgszgFfu72It8CvF8XseF6ZHuHZ5BOMQuRMkkHgIw3NXxWZLvegc49iLVEqFPQ+0bN85Hdp6HTN/zRNxL8Z01ckKUbmnM+7MgyT8D0oKwph7dfBJOWcdGxcgatQziVE6BBcr8+TzlFX/207Ux+3bh5j/H6/iJo2/K6mMHg69YGcYHDc+yDaD4P6jF5WFDQgFtRZPbr98pP7xwtwIDAQAB';

GRANT ROLE identifier($airbyte_role) TO USER identifier($airbyte_username);
GRANT USAGE ON WAREHOUSE identifier($airbyte_warehouse) TO ROLE identifier($airbyte_role);
GRANT OWNERSHIP ON DATABASE identifier($airbyte_database) TO ROLE identifier($airbyte_role);