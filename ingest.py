import argparse
import os
import sys
import subprocess
import logging

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Pages of listings to scrape per source. The daily run only needs the newest
# pages; pass a larger --max_pages to backfill after an outage.
parser = argparse.ArgumentParser(description='Run the job ingest pipeline')
parser.add_argument('--max_pages', type=int, default=20, help='Maximum number of listing pages to fetch per source')
max_pages = parser.parse_args().max_pages

# Define job sources
# cryptojobscom removed 2026-09-06: the board went dormant (last new posting
# July 2026, 5 stale listings). Re-add here to resume scraping it.
job_sources = ["web3career"]

# Create the list of scripts to run with arguments
python_scripts = []

# Add all fetch scripts with max_pages argument
for source in job_sources:
    python_scripts.append({
        "script": f"scrape/fetch_{source}.py", 
        "args": ["--max_pages", str(max_pages)],
        "critical": True 
    })

# Add all clean scripts with no arguments
for source in job_sources:
    python_scripts.append({
        "script": f"scrape/clean_{source}.py",
        "args": [],
        "critical": True  
    })

# Fetch full descriptions for jobs the clean step just upserted.
# Not critical: a description failure must not sink the scrape or inference.
python_scripts.append({
        "script": "scrape/fetch_descriptions.py",
        "args": ["--days", "45", "--limit", "400"],
        "critical": False
    })

# Add all infer scripts with no arguments
python_scripts.append({
        "script": f"infer/infer-mixed.py",
        "args": [],
        "critical": True  
    })


# Track overall success
success = True

# Run all scripts 
for script_info in python_scripts:
    script_name = script_info["script"]
    script_args = script_info["args"]
    is_critical = script_info.get("critical", False)
    
    command = ['python', script_name] + script_args
    logger.info(f"Running: {' '.join(command)}")
    
    try:
        # Run the subprocess with stdout and stderr directed to the parent process
        # This allows real-time logging while still capturing the return code
        result = subprocess.run(command, check=False)
        
        if result.returncode == 0:
            logger.info(f"Successfully finished {script_name}")
        else:
            logger.error(f"Error running {script_name}, return code: {result.returncode}")
            
            if is_critical:
                logger.critical(f"Critical script {script_name} failed - stopping pipeline")
                success = False
                break
            else:
                logger.warning(f"Non-critical script {script_name} failed - continuing with next script")
    
    except Exception as e:
        logger.error(f"Exception while running {script_name}: {e}")
        
        if is_critical:
            logger.critical(f"Critical script {script_name} failed - stopping pipeline")
            success = False
            break
        else:
            logger.warning(f"Non-critical script {script_name} failed - continuing with next script")

if success:
    logger.info("All critical scripts completed successfully")
    sys.exit(0)
else:
    logger.error("Pipeline failed due to critical script failure")
    sys.exit(1)