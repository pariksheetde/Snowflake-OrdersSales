# pip install snowflake-snowpark-python
# pip install snowflake-connector-python

from snowflake.snowpark.context import get_active_session
from snowflake.snowpark.functions import *
import snowflake.connector
from snowflake.snowpark import Session
import os
from config import connection_parameters

def cleanup():
    session = Session.builder.configs(connection_parameters).create()

    try:
        session.sql("DROP SCHEMA IF EXISTS ORDERS_SALES.BRONZE").collect()
        print("Schema BRONZE dropped successfully.")
        session.sql("DROP SCHEMA IF EXISTS ORDERS_SALES.SILVER").collect()
        print("Schema SILVER dropped successfully.")
        session.sql("DROP SCHEMA IF EXISTS ORDERS_SALES.GOLD").collect()
        print("Schema GOLD dropped successfully.")
        session.sql("DROP DATABASE IF EXISTS ORDERS_SALES").collect()
        print("Database ORDERS_SALES dropped successfully.")


    finally:
        session.close()

if __name__ == "__main__":
    cleanup()