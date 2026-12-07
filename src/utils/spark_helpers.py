import os
import sys
import shutil
import yaml
from pyspark.sql import SparkSession

import platform

def find_java_home():
    """Find a valid Java home without depending on a machine-specific path."""
    current_java_home = os.environ.get("JAVA_HOME")
    if current_java_home and os.path.isdir(current_java_home):
        return current_java_home

    project_java_home = r"C:\app\ASUS\product\26ai\dbhomeFree\jdk"
    if os.path.isdir(project_java_home):
        return project_java_home

    java_executable = shutil.which("java")
    if java_executable:
        java_home = os.path.dirname(os.path.dirname(os.path.abspath(java_executable)))
        if os.path.isdir(java_home):
            return java_home

    return None


# Programmatically set JAVA_HOME and HADOOP_HOME for Windows execution
if platform.system() == "Windows":
    base_dir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    java_home = find_java_home()
    if java_home:
        os.environ['JAVA_HOME'] = java_home
    hadoop_home = os.path.join(base_dir, "data", "hadoop")
    os.environ['HADOOP_HOME'] = hadoop_home
    os.environ['PATH'] = os.path.join(hadoop_home, "bin") + os.pathsep + os.environ.get('PATH', '')

# Ensure PySpark workers use the same python interpreter
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

def get_config_path():
    """Helper to resolve path to pipeline_config.yaml relative to project root."""
    base_dir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    return os.path.join(base_dir, "config", "pipeline_config.yaml")

def load_config():
    """Loads configuration settings from pipeline_config.yaml."""
    config_path = get_config_path()
    if not os.path.exists(config_path):
        raise FileNotFoundError(f"Configuration file not found at: {config_path}")
        
    with open(config_path, "r", encoding="utf-8") as f:
        config = yaml.safe_load(f)
    return config

def get_spark_session(app_name=None):
    """
    Initializes and returns a PySpark SparkSession configured for Delta Lake.
    """
    config = load_config()
    spark_conf = config.get("spark", {})
    
    app_name = app_name or spark_conf.get("app_name", "NYC_Taxi_Pipeline")
    master = spark_conf.get("master", "local[*]")
    delta_packages = spark_conf.get("delta_packages", "io.delta:delta-spark_2.12:3.0.0")
    # Automatically add PostgreSQL JDBC Driver package
    spark_packages = f"{delta_packages},org.postgresql:postgresql:42.6.0"
    
    # Start building SparkSession
    builder = SparkSession.builder \
        .appName(app_name) \
        .master(master) \
        .config("spark.jars.packages", spark_packages)
        
    # Apply extra spark configs
    extra_configs = spark_conf.get("configs", {})
    for key, val in extra_configs.items():
        builder = builder.config(key, val)
        
    # Build spark session
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    
    return spark

def get_lakehouse_path(layer_name):
    """
    Returns the path for a given lakehouse layer (bronze, silver, gold).
    Prioritizes local fallback directories for local development.
    """
    config = load_config()
    lakehouse_conf = config.get("lakehouse", {})
    
    # Default to local fallback path for local development
    local_fallback = lakehouse_conf.get("local_fallback", {})
    key_name = f"{layer_name}_path"
    if key_name in local_fallback:
        # Convert path to absolute to avoid relative path confusion
        base_dir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        rel_path = local_fallback[key_name].replace("./", "")
        return os.path.abspath(os.path.join(base_dir, rel_path))
        
    # Return DBFS/Cloud path if not found in local fallback
    return lakehouse_conf.get(key_name)
