# Untouch CT P3 Candidate Finder

A Connecticut-first P3 (public-private-partnership) candidate finder. The app builds a candidate universe from CT parcel/building data, enriches each site with OSINT signals (news, WARN notices, tax/foreclosure chatter), and scores leads with an explainable breakdown.

## Quick start (Windows-friendly)

1. Install Python 3.11+ from https://www.python.org/downloads/ (check the box to add Python to PATH).
2. Open Command Prompt or PowerShell in this folder.
3. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```
4. Run the app:
   ```bash
   python app.py
   ```
5. Open http://127.0.0.1:8000 in your browser.

## First run dataset setup

The app looks for `data/ct_parcels.csv` on startup. If it does not exist, it tries to automatically download the Connecticut parcel dataset from the CT open data portal.

If the automatic download fails, download the dataset manually:

1. Visit https://data.ct.gov/ or the CT GIS open data portal.
2. Search for **Statewide Parcel Map** and download the CSV.
3. Save the file as `data/ct_parcels.csv` in this repository.

The loader supports common column names like `lat`, `lon`, `acres`, `bldg_sqft`, `land_use`, `address`, `town`, and `owner`. Adjust the CSV headers or update `build_candidate_universe()` in `app.py` if your dataset uses different field names.

## What the refresh job does

- Builds the candidate universe from CT parcels/buildings.
- Filters for commercial/industrial/institutional land uses only.
- Applies minimum thresholds (default: 10 acres, 50,000 sqft if available).
- Adds OSINT signals:
  - Google News RSS
  - CT WARN notices page
  - Foreclosure/tax sale keyword news
- Scores candidates with an explainable breakdown.

## Notes

- The app uses disk caching for web requests and a 1 request/sec rate limit.
- Results only show candidates with at least **two** supporting signals.
- No paid APIs or "abandoned" labels are used.
