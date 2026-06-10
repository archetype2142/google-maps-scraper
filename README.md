# google-maps-scraper-pipeline

A one-command pipeline that scrapes Google Maps for any type of business across an entire US state.

**Input:** state name + what you're looking for  
**Output:** clean, deduplicated JSONL — one place per line, ready to import

---

## How it works

1. **Fetch places** — pulls every city, town, village, and neighbourhood in the state from OpenStreetMap (free, no API key)
2. **Generate queries** — builds one Google Maps search query per place per search term (e.g. `"coffee shops in Oakland CA"`)
3. **Scrape** — runs [`gosom/google-maps-scraper`](https://github.com/gosom/google-maps-scraper) via Docker across all queries with a live progress bar
4. **Deduplicate & filter** — deduplicates by Google CID/place_id, drops permanently-closed listings, writes clean JSONL

Interrupted runs resume automatically from a checkpoint — no work is lost.

---

## Requirements

- Python 3.10+
- [Docker](https://docs.docker.com/get-docker/) (running)
- `pip install requests`

---

## Installation

```bash
git clone https://github.com/yourname/google-maps-scraper-pipeline.git
cd google-maps-scraper-pipeline
pip install requests
```

No other dependencies. PyMuPDF, tabula, Java — none of that is needed.

---

## Usage

```bash
# One search term
python pipeline.py --state "California" --queries "coffee shops"

# Multiple search terms (runs each term across every place in the state)
python pipeline.py --state "Texas" --queries "restaurants" "food trucks" "food halls"

# Faster scraping (more parallel workers)
python pipeline.py --state "Florida" --queries "dentists" --concurrency 8

# Deeper results (scroll more pages per query — slower but more thorough)
python pipeline.py --state "New York" --queries "bookstores" --depth 2

# Re-process results without re-scraping
python pipeline.py --state "Ohio" --queries "car washes" --skip-scrape
```

### Resume after interruption

Just re-run the same command. The pipeline detects the checkpoint and picks up where it stopped:

```bash
# Interrupted at 5,000 / 30,790 queries
python pipeline.py --state "California" --queries "coffee shops"
# → Checkpoint: 5,000 / 30,790 queries already done
# → Resuming : 25,790 queries remaining
```

### Force flags

| Flag | Effect |
|------|--------|
| `--force` | Re-run all 4 steps from scratch |
| `--force-places` | Re-fetch places from OpenStreetMap |
| `--force-queries` | Regenerate the query list |
| `--force-scrape` | Re-run Docker scraper, clearing checkpoint |
| `--skip-scrape` | Skip Docker entirely, re-process existing raw.json |

---

## Output

```
output/
  places/
    california.json          ← OSM place index (cached; re-used on next run)
  queries/
    california.txt           ← one search query per line
  results/
    california/
      results_clean.jsonl    ← deduplicated open places  ← use this
      excluded_closed.jsonl  ← permanently-closed places (excluded)
      raw.json               ← full raw scraper output
  logs/
    california.log           ← full timestamped log (appended across runs)
```

Each line in `results_clean.jsonl` is a JSON object with fields like:

```json
{
  "title": "Blue Bottle Coffee",
  "category": "Coffee shop",
  "categories": ["Coffee shop", "Café"],
  "address": "300 Webster St, Oakland, CA 94607",
  "complete_address": { "city": "Oakland", "state": "CA", "zip": "94607" },
  "phone": "+1 510-653-3394",
  "website": "https://bluebottlecoffee.com",
  "rating": 4.4,
  "reviews_count": 812,
  "latitude": 37.8044,
  "longitude": -122.2712,
  "cid": "12345678901234567890",
  "place_id": "ChIJ...",
  "link": "https://www.google.com/maps/place/..."
}
```

---

## Scale

| State | Places | Queries (1 term) | Est. time at `-c 4` |
|-------|--------|-----------------|---------------------|
| Rhode Island | ~300 | ~300 | ~1 hr |
| New York | ~5,000 | ~5,000 | ~22 hrs |
| California | ~6,000 | ~6,000 | ~26 hrs |
| Texas | ~8,000 | ~8,000 | ~35 hrs |

Each additional `--queries` term multiplies query count and time. Raise `--concurrency` to 8–16 on a fast machine to reduce wall time proportionally.

---

## Tips

- **Dedup across terms is automatic.** If a place appears under both `"restaurants"` and `"food trucks"`, it's written once to `results_clean.jsonl`.
- **Places file is cached.** After the first run, `output/places/california.json` is reused instantly on subsequent runs.
- **Logs append.** `output/logs/california.log` accumulates across runs — good for auditing what happened across multiple sessions.
- **raw.json is append-safe.** Resume runs append a chunk to `raw.json`; the dedup step handles any overlap.

---

## License

MIT
