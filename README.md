# sparql-log-analysis
Project to extract and analyze SPARQL log files

## Data

The script analyses the Bio2RDF SPARQL query logs (January 2019 to July 2021,
3,868,246 queries from 32 public endpoints), published on Zenodo:

> Dumontier, M. (2026). *Bio2RDF SPARQL query logs, January 2019 to July 2021* (Version 1.0) [Data set]. Zenodo. https://doi.org/10.5281/zenodo.25190645

The script downloads the file (63 MB, gzipped CSV) automatically and verifies its checksum.

## Install

Create and activate virtual environment

```bash
python -m venv .venv
source .venv/bin/activate
```

Install dependencies
```bash
pip install -e .
```


Optionally set the data folder in an `.env` file (default `./data`):
```bash
DATA_FOLDER=./data
```

## Run

The script downloads the Bio2RDF SPARQL logs from Zenodo, removes
HTTP parameters, aggregates identical queries, then parses each distinct query with
rdflib and writes `bio2rdf-sparql-log-results.csv` (query, translated query, status)
to the data folder.

```bash
python src/analyze_sparql_logs.py [--dir DATA_DIR] [--limit N] [--workers J]
```

| Option | Meaning |
|--------|---------|
| `-w`, `--dir` | Data folder (overrides `DATA_FOLDER`) |
| `-n`, `--limit` | Only parse the first N distinct queries, for testing |
| `-j`, `--workers` | Number of parallel worker processes (default 16) |

With hatch: `hatch run python src/analyze_sparql_logs.py`.

Queries are parsed in separate processes rather than threads, because rdflib's SPARQL
parser is not thread-safe. A 50-query sample of the output is in
[`examples/`](examples/bio2rdf-sparql-log-results-sample.csv).
