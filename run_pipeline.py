import os
import sys
import argparse
import subprocess

def run_script(script_path, args=[]):
    """Runs a Python script using the virtual environment's interpreter."""
    venv_python = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".venv", "Scripts", "python.exe")
    if not os.path.exists(venv_python):
        # Fallback to current sys.executable if venv python is not found
        venv_python = sys.executable
        
    cmd = [venv_python, script_path] + args
    print(f"\n>>> Running: {' '.join(cmd)}")
    result = subprocess.run(cmd)
    if result.returncode != 0:
        print(f"\n[ERROR] Script {script_path} failed with return code {result.returncode}")
        sys.exit(result.returncode)
    print(f">>> Finished: {script_path} successfully.\n")

def main():
    parser = argparse.ArgumentParser(description="NYC Yellow Taxi Pipeline Local Runner")
    parser.add_argument("--test", action="store_true", help="Process January of the configured start year")
    parser.add_argument("--skip-download", action="store_true", help="Skip the raw data download step")
    args = parser.parse_args()
    
    workspace_dir = os.path.dirname(os.path.abspath(__file__))
    
    # 1. Download Ingestion Step
    if not args.skip_download:
        download_script = os.path.join(workspace_dir, "src", "ingestion", "download_nyc_taxi.py")
        # Run download script (takes care of checking local files)
        run_script(download_script)
    else:
        print(">>> Skipping download step as requested.")
        
    # 2. Bronze to Silver Step
    bronze_to_silver_script = os.path.join(workspace_dir, "src", "jobs", "bronze_to_silver.py")
    if args.test:
        from src.ingestion.download_nyc_taxi import load_pipeline_config, resolve_download_years

        sample_month = f"{resolve_download_years(load_pipeline_config())[0]}-01"
        test_file = os.path.join(workspace_dir, "data", "raw", f"yellow_tripdata_{sample_month}.parquet")
        # Ensure the test file exists, if not try downloading it
        if not os.path.exists(test_file):
            print(f"[WARNING] Test file {test_file} not found. Attempting download...")
            download_script = os.path.join(workspace_dir, "src", "ingestion", "download_nyc_taxi.py")
            run_script(download_script)
            
        if not os.path.exists(test_file):
            print(f"[ERROR] Could not find test file {test_file}. Exiting.")
            sys.exit(1)
            
        print(f">>> Running Bronze to Silver in TEST mode (processing {sample_month} only)...")
        run_script(bronze_to_silver_script, ["--input-file", test_file])
    else:
        print(">>> Running Bronze to Silver in FULL mode (processing the configured source years)...")
        run_script(bronze_to_silver_script)
        
    # 3. Silver to Gold Step
    silver_to_gold_script = os.path.join(workspace_dir, "src", "jobs", "silver_to_gold.py")
    print(">>> Running Silver to Gold step...")
    run_script(silver_to_gold_script)
    
    print("=== NYC TAXI DATA PIPELINE COMPLETED SUCCESSFULLY ===")

if __name__ == "__main__":
    main()
