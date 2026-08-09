USE ROLE ACCOUNTADMIN;

SET airflow_role       = 'AIRFLOW_ROLE';
SET airflow_username   = 'AIRFLOW_USER';
SET airflow_warehouse  = 'AIRFLOW_WAREHOUSE';
SET analytics_database = 'ANALYTICS_DB';
SET raw_database       = 'SADA_DB';

CREATE ROLE IF NOT EXISTS identifier($airflow_role);
GRANT ROLE identifier($airflow_role) TO ROLE SYSADMIN;

CREATE WAREHOUSE IF NOT EXISTS identifier($airflow_warehouse)
  WAREHOUSE_SIZE = XSMALL
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE;

CREATE DATABASE IF NOT EXISTS identifier($analytics_database);

CREATE USER IF NOT EXISTS identifier($airflow_username)
  DEFAULT_ROLE = $airflow_role
  DEFAULT_WAREHOUSE = $airflow_warehouse
  TYPE = SERVICE
  RSA_PUBLIC_KEY = 'MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAkTYr4+KGyJCnxfboL3Jx9/Wz8XSv5jNaA73OCQySCwrtvl5k6kOoDwhCR/4QJC1LIJ26FDHtEEqSi04lqgmxZ56HVq85q6uOFIXqiHbs3clCDwlw/CyvHqx3EFshwCkC0XWLqeSZqu50UD5g+s/08A0SktPrOOoJ0yvbvSH9E/X7c4LIxOX07rZpVp2ON3NDVwGMjFTSXOs+p/kCfflSO4PzinkIX8f10OLG3XY13YESeU09eWmiElcgukPylgf2K+FneuHDhf8UUUh+HoM/Db13CBKDgjNluOuVw1mhR7kCf2BM9o+xKgi3DMR/huU59VzMeUZ13HuHILOLZJkNPwIDAQAB';

GRANT ROLE identifier($airflow_role) TO USER identifier($airflow_username);
GRANT USAGE ON WAREHOUSE identifier($airflow_warehouse) TO ROLE identifier($airflow_role);

GRANT USAGE  ON DATABASE identifier($raw_database) TO ROLE identifier($airflow_role);

GRANT USAGE  ON ALL SCHEMAS    IN DATABASE identifier($raw_database) TO ROLE identifier($airflow_role);
GRANT USAGE  ON FUTURE SCHEMAS IN DATABASE identifier($raw_database) TO ROLE identifier($airflow_role);

GRANT SELECT ON ALL TABLES     IN DATABASE identifier($raw_database) TO ROLE identifier($airflow_role);
GRANT SELECT ON FUTURE TABLES  IN DATABASE identifier($raw_database) TO ROLE identifier($airflow_role);

GRANT SELECT ON ALL VIEWS      IN DATABASE identifier($raw_database) TO ROLE identifier($airflow_role);
GRANT SELECT ON FUTURE VIEWS   IN DATABASE identifier($raw_database) TO ROLE identifier($airflow_role);

GRANT OWNERSHIP ON DATABASE identifier($analytics_database) TO ROLE identifier($airflow_role);

SHOW GRANTS TO ROLE AIRFLOW_ROLE;
SHOW GRANTS TO USER AIRFLOW_USER;
