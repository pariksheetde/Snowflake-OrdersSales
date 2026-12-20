from snowflake.snowpark.context import get_active_session
from snowflake.snowpark.functions import *
import snowflake.connector
from snowflake.snowpark import Session
import os
import pandas as pd
from Config import connection_parameters

# Create a Snowflake session
session = Session.builder.configs(connection_parameters).create()