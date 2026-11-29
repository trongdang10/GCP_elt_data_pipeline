import asyncio
import aiohttp
import csv
import logging
import re
import json
from pathlib import Path

##############################################
# CONFIG: Domain list, crawling params
##############################################

TOP_LEVEL_DOMAINS = [
    'de', 'com', 'co.uk', 'fr', 'es', 'it', 'nl', 'se', 'no', 'fi',
    'at', 'ch', 'dk', 'pl', 'pt', 'ie', 'sg', 'vn', 'co.id', 'co.th'
]

DOMAIN_PREFIX = "https://www.glamira."
PRODUCT_PATH = "/catalog/product/view/id/"   # final URL = domain + product_path + pid

INPUT_FILE = Path("output/product_id_urls.csv")  # Only product_id, no URL needed
OUTPUT_DIR = Path("output")
LOG_DIR = Path("logs")

BATCH_SIZE = 5000
CONCURRENCY = 20
REQUEST_TIMEOUT = 20
RETRIES = 2

##############################################
# LOGGING SETUP
##############################################

LOG_DIR.mkdir(exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(LOG_DIR / "product_name_crawler_v2.log"),
        logging.StreamHandler()
    ]
)

##############################################
# REGEX TO EXTRACT react_data JSON BLOCK
##############################################

RE_REACT = re.compile(r"var\s+react_data\s*=\s*(\{.*?\});", re.DOTALL)


##############################################
# clean JSON-like react_data block if malformed
##############################################
def clean_react_data(raw: str) -> str:
    data = raw.strip().rstrip(";")
    data = re.sub(r"(\w+)\s*:", r'"\1":', data)
    data = data.replace("'", '"')
    data = data.replace("undefined", "null")
    data = re.sub(r",\s*}", "}", data)
    return data


##############################################
# Parse react_data from HTML
##############################################
def parse_react_data(html: str):
    match = RE_REACT.search(html)
    if not match:
        return None

    raw = match.group(1)
    try:
        return json.loads(raw)
    except:
        try:
            return json.loads(clean_react_data(raw))
        except:
            return None


##############################################
# SINGLE DOMAIN ATTEMPT
# Try one domain for one PID
##############################################
async def fetch_from_domain(session, pid: str, tld: str):
    url = f"{DOMAIN_PREFIX}{tld}{PRODUCT_PATH}{pid}"

    for attempt in range(RETRIES + 1):
        try:
            async with session.get(url, timeout=REQUEST_TIMEOUT) as resp:
                if resp.status != 200:
                    return None

                html = await resp.text()
                data = parse_react_data(html)
                if data:
                    return {
                        "pid": pid,
                        "name": data.get("name"),
                        "sku": data.get("sku"),
                        "product_type": data.get("product_type"),
                        "domain": tld
                    }

                return None

        except Exception:
            await asyncio.sleep(2 ** attempt)

    return None


##############################################
# MAIN LOGIC TO SEARCH THROUGH DOMAIN LIST
##############################################
async def fetch_one_product(session, pid: str, sem):
    async with sem:
        for tld in TOP_LEVEL_DOMAINS:
            result = await fetch_from_domain(session, pid, tld)
            if result:
                return result, "success"

        return None, "not_found"


##############################################
# OUTPUT CSV ROTATION
##############################################
def open_writer(idx: int):
    OUTPUT_DIR.mkdir(exist_ok=True)
    path = OUTPUT_DIR / f"product_names_v2_{idx:04d}.csv"
    f = path.open("w", newline="", encoding="utf-8")
    w = csv.writer(f)
    w.writerow(["product_id", "name", "sku", "product_type", "domain_found"])
    return f, w, path


##############################################
# MAIN ORCHESTRATION
##############################################
async def main():
    product_ids = []

    # Load product IDs
    with INPUT_FILE.open("r", encoding="utf-8") as f:
        reader = csv.reader(f)
        for row in reader:
            pid = row[0].strip()
            if pid:
                product_ids.append(pid)

    logging.info(f"Loaded {len(product_ids)} product IDs")

    sem = asyncio.Semaphore(CONCURRENCY)
    timeout = aiohttp.ClientTimeout(total=None)
    connector = aiohttp.TCPConnector(limit=CONCURRENCY)

    session = aiohttp.ClientSession(timeout=timeout, connector=connector)

    file_idx = 1
    current_rows = 0
    csv_file, writer, current_path = open_writer(file_idx)

    tasks = [fetch_one_product(session, pid, sem) for pid in product_ids]

    success_count = 0
    not_found_count = 0

    for pid, task in zip(product_ids, asyncio.as_completed(tasks)):
        result, status = await task

        if result:
            writer.writerow([
                result["pid"],
                result["name"],
                result["sku"],
                result["product_type"],
                result["domain"]
            ])
            success_count += 1

        else:
            not_found_count += 1

        current_rows += 1

        # rotate CSV
        if current_rows >= BATCH_SIZE:
            csv_file.close()
            file_idx += 1
            current_rows = 0
            csv_file, writer, current_path = open_writer(file_idx)

    await session.close()

    logging.info(f"Done. Success: {success_count}, Not found: {not_found_count}")

    ############################################################
    # MERGE ALL CSV OUTPUT FILES INTO ONE FINAL FILE
    ############################################################
    final_output = OUTPUT_DIR / "product_names_v2_final.csv"
    logging.info("Merging all CSV batch files into %s", final_output)

    csv_files = sorted(OUTPUT_DIR.glob("product_names_v2_*.csv"))

    with final_output.open("w", newline="", encoding="utf-8") as fout:
        writer = None

        for idx, csv_path in enumerate(csv_files):
            with csv_path.open("r", encoding="utf-8") as fin:
                reader = csv.reader(fin)
                header = next(reader)

                # Write header only once (from the first file)
                if writer is None:
                    writer = csv.writer(fout)
                    writer.writerow(header)

                # Write data rows
                for row in reader:
                    writer.writerow(row)

    logging.info("Merged %d files into %s", len(csv_files), final_output)


##############################################
# ENTRY POINT
##############################################
if __name__ == "__main__":
    asyncio.run(main())
