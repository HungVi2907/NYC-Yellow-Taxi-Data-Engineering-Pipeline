import logging
from src.utils.spark_helpers import load_config

# Set up logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("DB_Helpers")

def get_db_properties():
    """
    Reads database configuration and returns JDBC connection details.
    Returns None if database configuration is not provided or incomplete.
    """
    try:
        config = load_config()
        db_conf = config.get("database", {})
        
        if not db_conf:
            logger.warning("No 'database' section found in pipeline_config.yaml. Skipping Postgres load.")
            return None
            
        required_keys = ["host", "port", "dbname", "user", "password"]
        if not all(k in db_conf for k in required_keys):
            logger.warning("Database configuration is incomplete in pipeline_config.yaml. Skipping Postgres load.")
            return None
            
        host = db_conf["host"]
        port = db_conf["port"]
        dbname = db_conf["dbname"]
        user = db_conf["user"]
        password = db_conf["password"]
        
        # If user/password are default placeholders or empty, treat as not configured
        if not user or user in ["your_username", "your_user"] or not password or password == "your_password":
            logger.warning("Database credentials are default placeholders or empty in pipeline_config.yaml. Skipping Postgres load.")
            return None
            
        url = f"jdbc:postgresql://{host}:{port}/{dbname}"
        properties = {
            "user": user,
            "password": password,
            "driver": "org.postgresql.Driver"
        }
        
        return url, properties
    except Exception as e:
        logger.error(f"Error reading database configuration: {e}")
        return None

def write_to_postgres(df, table_name, mode="overwrite"):
    """
    Writes a Spark DataFrame to a PostgreSQL table via JDBC.
    Falls back gracefully if database is not configured.
    """
    db_details = get_db_properties()
    if db_details is None:
        logger.warning(f"PostgreSQL not configured or offline. Table '{table_name}' will NOT be written to PostgreSQL.")
        return False
        
    url, properties = db_details
    try:
        logger.info(f"Writing DataFrame to PostgreSQL table '{table_name}' using mode '{mode}'...")
        # Write to JDBC
        df.write.jdbc(url=url, table=table_name, mode=mode, properties=properties)
        logger.info(f"Successfully wrote table '{table_name}' to PostgreSQL.")
        return True
    except Exception as e:
        logger.error(f"Failed to write table '{table_name}' to PostgreSQL: {e}")
        logger.warning("Make sure PostgreSQL is running, the database exists, and the JDBC driver is loaded.")
        return False
