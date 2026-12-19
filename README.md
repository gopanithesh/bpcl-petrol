# BPCL All-India Petrol Pump Scraper (`bpcl-petrol`)

A Python data-collection pipeline for discovering and exporting Bharat Petroleum Corporation Limited (BPCL) retail fuel stations across India using BPCL's OAuth 2.0-protected Retail Locator API, a uniform geographic grid search, concurrent worker fan-out, automatic token refresh, `roId`-based deduplication, and Excel export.

---

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Component-by-Component Walkthrough](#component-by-component-walkthrough)
  - [1. Configuration & Credential Guard](#1-configuration--credential-guard)
  - [2. OAuth 2.0 Token Management](#2-oauth-20-token-management)
  - [3. Geographic Grid Generation & Spatial Coverage](#3-geographic-grid-generation--spatial-coverage)
  - [4. Concurrent Request Execution & Retry Logic](#4-concurrent-request-execution--retry-logic)
  - [5. Deduplication & Thread-Safety Model](#5-deduplication--thread-safety-model)
  - [6. Schema Normalization & Excel Export](#6-schema-normalization--excel-export)
- [API Contracts & Field Mapping](#api-contracts--field-mapping)
- [Repository Structure](#repository-structure)
- [Setup & Usage](#setup--usage)
- [Configuration Reference](#configuration-reference)
- [Known Limitations & Design Trade-offs](#known-limitations--design-trade-offs)
- [Sample Data Disclaimers](#sample-data-disclaimers)

---

## Architecture Overview

The pipeline is implemented as a single-module batch ETL script ([`bpcl_all_india_scraper.py`](bpcl_all_india_scraper.py)) structured around four stages: **Authenticate**, **Tile**, **Fan-Out Query**, and **Deduplicate & Export**.

```mermaid
flowchart TD
    Start["Startup: Read BPCL_CLIENT_ID and BPCL_CLIENT_SECRET"] --> AuthCheck{"Credentials present?"}
    AuthCheck -- "No" --> Fail["Raise RuntimeError and exit"]
    AuthCheck -- "Yes" --> TokenReq["POST OAuth2 Token Endpoint (client_credentials)"]
    TokenReq --> TokenStore["Store initial Bearer TOKEN and HEADERS"]
    TokenStore --> GridGen["Generate Lat/Lon Grid: 6.0-37.5 N, 68.0-97.5 E, step 0.18 deg (176 x 164 = 28,864 points)"]
    GridGen --> Pool["ThreadPoolExecutor (max_workers = 10)"]

    subgraph Workers ["Worker Threads (I/O-Bound HTTP Fan-Out)"]
        Pool --> SearchCall["GET rolocators (radius = 20,000 m, attempt 1..3)"]
        SearchCall --> StatusCheck{"HTTP Response"}
        StatusCheck -- "200 OK" --> ReturnPOS["Return pointOfServices list"]
        StatusCheck -- "401 Unauthorized" --> RefreshToken["Re-fetch OAuth token and update HEADERS"]
        RefreshToken --> SearchCall
        StatusCheck -- "Error / Timeout" --> Backoff["Sleep 2s and retry (max 3 attempts, else empty list)"]
        Backoff --> SearchCall
    end

    ReturnPOS --> Collector["Main Thread: tqdm(as_completed(futures))"]
    Collector --> Dedup["Deduplicate in dict keyed by roId (skip missing roId)"]
    Dedup --> Normalize["Flatten address, geoPoint, fuels, amenities, weekday prices"]
    Normalize --> Sort["Build pandas DataFrame and sort by State"]
    Sort --> Export["Write BPCL_All_India_Stations.xlsx"]
```

### Runtime Interaction Sequence

```mermaid
sequenceDiagram
    autonumber
    participant Main as Main Thread
    participant Auth as BPCL OAuth Server
    participant Pool as ThreadPoolExecutor (10 workers)
    participant API as BPCL Retail Locator API

    Main->>Main: Validate BPCL_CLIENT_ID & BPCL_CLIENT_SECRET
    Main->>Auth: POST /authorizationserver/oauth/token (client_credentials)
    Auth-->>Main: 200 OK (access_token)
    Main->>Main: Build 28,864 (lat, lon) grid coordinates
    Main->>Pool: Submit process(lat, lon) for all grid points

    loop For each grid coordinate (up to 3 attempts)
        Pool->>API: GET /retail/v2/bpcl/retail/rolocators (Bearer TOKEN)
        alt Token expired (HTTP 401)
            API-->>Pool: 401 Unauthorized
            Pool->>Auth: POST /authorizationserver/oauth/token
            Auth-->>Pool: 200 OK (new access_token)
            Pool->>API: Retry GET /rolocators with refreshed TOKEN
        else Transient network/HTTP error
            API-->>Pool: Timeout or 4xx/5xx error
            Note over Pool: Sleep 2 seconds before next attempt
        end
        API-->>Pool: 200 OK (pointOfServices JSON array)
        Pool-->>Main: Return station list via future.result()
        Main->>Main: Upsert records[roId] on main thread
    end

    Main->>Main: Convert records.values() to DataFrame, sort by State
    Main->>Main: Export BPCL_All_India_Stations.xlsx
```

---

## Component-by-Component Walkthrough

### 1. Configuration & Credential Guard

At module load, the script reads `BPCL_CLIENT_ID` and `BPCL_CLIENT_SECRET` via `os.getenv()`. If either variable is missing or empty, it immediately raises a `RuntimeError` before initiating any network calls or allocating grid structures. No secrets are stored in source code.

### 2. OAuth 2.0 Token Management

- **Endpoint**: `https://api.cep.bpcl.in/authorizationserver/oauth/token`
- **Grant Type**: `client_credentials` (`application/x-www-form-urlencoded` payload via `requests.post(..., data=..., timeout=30)`)
- **Lifecycle**:
  1. `get_token()` obtains an initial access token at startup and initializes module-level `TOKEN` and `HEADERS = {"Authorization": f"Bearer {TOKEN}"}`.
  2. During scraping, if `search(lat, lon)` receives `HTTP 401`, it invokes `get_token()`, updates global `TOKEN` and `HEADERS`, and immediately `continue`s to the next iteration in the 3-attempt loop.

### 3. Geographic Grid Generation & Spatial Coverage

Because the locator API searches within a fixed radius around a single coordinate pair rather than returning the entire national catalog in one call, the script partitions India's geographic bounding box into a uniform latitude/longitude mesh:

- **Latitude bounds**: `6.0° N` to `37.5° N` (`LAT_MIN` to `LAT_MAX`)
- **Longitude bounds**: `68.0° E` to `97.5° E` (`LON_MIN` to `LON_MAX`)
- **Grid spacing**: `GRID_STEP = 0.18°`
- **Search radius**: `RADIUS = 20000` meters (20 km)

#### Coverage Geometry

In an IEEE-754 floating-point loop (`while lat <= 37.5` and `while lon <= 97.5` stepping by `0.18`), the generator produces:

- **176** latitude steps (`6.0°` through `37.5°`)
- **164** longitude steps (`68.0°` through `97.34°`)
- **28,864** total grid points (`176 × 164`), each rounded to 5 decimal places (`round(val, 5)`).

Why `0.18°` spacing with a `20 km` radius avoids spatial gaps:

- One degree of latitude is approximately $111\text{ km}$, so $\Delta y \approx 0.18 \times 111 \approx 20.0\text{ km}$.
- One degree of longitude shrinks with latitude as $111.32 \cos(\phi)\text{ km}$, so $\Delta x$ ranges from $\approx 19.9\text{ km}$ at $6^\circ\text{ N}$ down to $\approx 15.9\text{ km}$ at $37.5^\circ\text{ N}$.
- The worst-case distance from any interior point in a $20\text{ km} \times 20\text{ km}$ grid cell to its nearest grid center is the half-diagonal $\frac{\sqrt{20^2 + 20^2}}{2} \approx 14.14\text{ km} < 20\text{ km}$.
- Because $14.14\text{ km}$ is well inside the $20\text{ km}$ query radius, adjacent circular searches overlap deliberately to prevent missed stations between grid vertices.

### 4. Concurrent Request Execution & Retry Logic

- `ThreadPoolExecutor(max_workers=MAX_WORKERS)` (default `10`) submits all `28,864` `process(point)` tasks concurrently.
- Each `search(lat, lon)` call uses a `60`-second HTTP timeout (`timeout=60`) and runs up to **3 attempts**:
  - `HTTP 401`: refreshes the bearer token and retries without sleeping.
  - Non-2xx status (`r.raise_for_status()`) or network/JSON exception: sleeps `2` seconds (`time.sleep(2)`) and retries.
  - Exhausted retries: returns `[]` so one failing coordinate does not abort the entire national run.

### 5. Deduplication & Thread-Safety Model

Because overlapping 20 km search circles capture the same fuel station across multiple neighboring grid queries, deduplication is essential:

- **Primary Key**: `s.get("roId")` (BPCL Retail Outlet ID). Records lacking `roId` are skipped.
- **Last-Write-Wins Upsert**: `records[roid] = {...}` ensures exactly one row per unique `RO_ID`.
- **Thread-Safety by Main-Thread Ownership**: Worker threads only perform HTTP requests and return `pointOfServices` lists. All writes to the shared `records` dictionary happen exclusively on the **main thread** inside the `for future in tqdm(as_completed(futures), total=len(futures)):` loop, avoiding dictionary race conditions without explicit locks.

### 6. Schema Normalization & Excel Export

Once all `28,864` futures resolve:

1. Extracted values are flattened from nested JSON objects (`address`, `address.region`, `geoPoint`) and arrays (`fuelAvailable`, `amenities`, `weekDayFuelPriceList`).
2. `pd.DataFrame(records.values())` constructs a tabular dataset.
3. `df.sort_values("State")` orders outlets alphabetically by state name.
4. `df.to_excel(OUTPUT, index=False)` writes the final workbook to `BPCL_All_India_Stations.xlsx`.

---

## API Contracts & Field Mapping

### HTTP Endpoints

| Purpose | Method | Endpoint | Auth |
| --- | --- | --- | --- |
| Token Issuance | `POST` | `https://api.cep.bpcl.in/authorizationserver/oauth/token` | Form body (`client_id`, `client_secret`, `grant_type=client_credentials`) |
| Station Search | `GET` | `https://api.cep.bpcl.in/retail/v2/bpcl/retail/rolocators` | `Authorization: Bearer <token>` |

### Search Query Parameters

| Parameter | Value Sent | Description |
| --- | --- | --- |
| `latitude` | Grid point latitude | Center latitude in decimal degrees |
| `longitude` | Grid point longitude | Center longitude in decimal degrees |
| `radius` | `20000` | Search radius in meters |
| `amenities` | `"All_Amenities"` | Include stations across all amenity types |
| `fuelStationCategory` | `"All"` | Include all fuel station categories |
| `channel` | `"Web"` | Client channel identifier |
| `accountId` | `""` | Empty string (unscoped anonymous/retail query) |

### Output Column Schema (18 Columns)

| Output Column | Source JSON Path | Transformation / Format |
| --- | --- | --- |
| `RO_ID` | `s.roId` | Unique station key for deduplication |
| `Name` | `s.name` | Direct string |
| `Display Name` | `s.displayName` | Direct string |
| `Address` | `s.address.formattedAddress` | Direct string |
| `Line1` | `s.address.line1` | Direct string |
| `Line2` | `s.address.line2` | Direct string |
| `District` | `s.address.district` | Direct string |
| `Town` | `s.address.town` | Direct string |
| `State` | `s.address.region.name` | Direct string (used for sorting) |
| `PIN` | `s.address.postalCode` | Direct string |
| `Latitude` | `s.geoPoint.latitude` | Numeric/float coordinate |
| `Longitude` | `s.geoPoint.longitude` | Numeric/float coordinate |
| `Phone` | `s.telephone` | Direct string |
| `Cell` | `s.address.cellphone` | Direct string |
| `Email` | `s.email` | Direct string |
| `Fuel Available` | `s.fuelAvailable[]` | Comma-separated (`", ".join(...)`) |
| `Amenities` | `s.amenities[]` | Comma-separated (`", ".join(...)`) |
| `Fuel Prices` | `s.weekDayFuelPriceList[]` | Pipe-separated `displayName=price` pairs (`" \| ".join(...)`) |

---

## Repository Structure

| File | Description |
| --- | --- |
| [`bpcl_all_india_scraper.py`](bpcl_all_india_scraper.py) | Main scraper script containing configuration, OAuth2 auth, grid builder, concurrent workers, deduplication, and Excel export. |
| [`requirements.txt`](requirements.txt) | Core Python package dependencies (`pandas`, `requests`, `tqdm`). Note: `openpyxl` must also be installed for `.xlsx` export. |
| [`sample_synthetic_12_records.csv`](sample_synthetic_12_records.csv) | 12-row synthetic CSV matching the exact 18-column scraper output schema for schema inspection and demos. |
| [`BPCL_Sample.xlsx`](BPCL_Sample.xlsx) | Sample Excel workbook (`Sheet1`, 209 outlet rows + 1 header row = 210 rows) illustrating real-world output formatting; note this sample workbook also includes an extra blank-header column B (`BPCL`) alongside the 18 standard columns. |
| [`.gitignore`](.gitignore) | Excludes `.env`, virtual environments (`.venv/`, `venv/`), Python bytecode caches, and `*.log` files. |
| [`README.md`](README.md) | Project documentation and full architecture guide. |

---

## Setup & Usage

### Prerequisites

- Python 3.10 or compatible
- Authorized BPCL API credentials (`BPCL_CLIENT_ID` and `BPCL_CLIENT_SECRET`)

### 1. Create Virtual Environment & Install Dependencies

**Windows (PowerShell):**

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt openpyxl
```

**macOS / Linux (Bash):**

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt openpyxl
```

> `pandas.DataFrame.to_excel()` requires `openpyxl` to write `.xlsx` workbooks, so install `openpyxl` alongside `requirements.txt`.

### 2. Configure API Credentials

**Windows (PowerShell):**

```powershell
$env:BPCL_CLIENT_ID = "your_client_id"
$env:BPCL_CLIENT_SECRET = "your_client_secret"
```

**macOS / Linux (Bash):**

```bash
export BPCL_CLIENT_ID="your_client_id"
export BPCL_CLIENT_SECRET="your_client_secret"
```

### 3. Run the Scraper

```bash
python bpcl_all_india_scraper.py
```

The CLI prints the generated grid count (`Grid Points : 28864`), renders a `tqdm` progress bar across all futures, prints the unique station total (`Stations Found : <N>`), and writes `BPCL_All_India_Stations.xlsx` to the current working directory.

---

## Configuration Reference

Constants are defined at the top of [`bpcl_all_india_scraper.py`](bpcl_all_india_scraper.py):

| Constant | Default | Role |
| --- | --- | --- |
| `RADIUS` | `20000` | Search radius per query in meters |
| `GRID_STEP` | `0.18` | Latitude/longitude grid increment in decimal degrees |
| `MAX_WORKERS` | `10` | Maximum concurrent threads in `ThreadPoolExecutor` |
| `LAT_MIN` / `LAT_MAX` | `6.0` / `37.5` | Southern and northern latitude bounds |
| `LON_MIN` / `LON_MAX` | `68.0` / `97.5` | Western and eastern longitude bounds |
| `OUTPUT` | `"BPCL_All_India_Stations.xlsx"` | Destination Excel file path |

---

## Known Limitations & Design Trade-offs

Understanding these behaviors in the current implementation helps when extending or operating the scraper at scale:

1. **Unsynchronized `401` Token Refresh**: `TOKEN` and `HEADERS` are module-level globals mutated without a `threading.Lock`. If the token expires mid-run, multiple worker threads may detect `401` simultaneously and trigger redundant `get_token()` requests before all threads see the updated header.
2. **No HTTP Session Reuse**: `requests.get()` and `requests.post()` are called directly per request rather than via a thread-local or pooled `requests.Session()`, meaning TLS connections are not reused across the 28,864 calls.
3. **Rectangular Bounding Box Overhead**: The uniform rectangle (`6.0°–37.5° N`, `68.0°–97.5° E`) includes ocean and non-Indian landmass tiles. Adding a coarse polygon mask (e.g., GeoJSON/Shapely India boundary check) would cut unnecessary API requests substantially.
4. **In-Memory Accumulation (No Checkpointing)**: All results remain in `records` in memory until execution completes. An interrupted run loses progress unless periodic checkpoints are added.
5. **Silent Exhaustion & Empty-Result Edge Case**: After 3 failed attempts, `search()` returns `[]` without logging the failed coordinate. Additionally, if zero stations are returned across the entire run, `df.sort_values("State")` will raise a `KeyError` because `records.values()` is empty.
6. **API Result Caps**: If the API enforces a per-query result limit in dense metro clusters within a 20 km radius, lowering `GRID_STEP` and `RADIUS` (or adding adaptive quadtree subdivision) may be necessary for complete coverage.

---

## Sample Data Disclaimers

- **Synthetic Sample ([`sample_synthetic_12_records.csv`](sample_synthetic_12_records.csv))**: Contains 12 purely synthetic test rows matching the scraper's 18-column schema (`SYN-BPCL-0001` through `SYN-BPCL-0012`). Names, addresses, phone numbers, `example.com` emails, coordinates, and `0.00` prices are placeholders generated for schema inspection and demos.
- **Sample Workbook ([`BPCL_Sample.xlsx`](BPCL_Sample.xlsx))**: Included for reviewing outlet formatting (`209` station rows). Verify sheet contents, freshness, and redistribution permissions before relying on or republishing its data. Fuel availability, amenities, and weekday prices reflect point-in-time snapshots only.
