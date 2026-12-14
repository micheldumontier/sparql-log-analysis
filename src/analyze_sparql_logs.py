import argparse
import hashlib
import os
import re
import time
from dotenv import load_dotenv

import pandas as pd
import requests
from rdflib.plugins.sparql.algebra import (
    translateAlgebra,
    translateQuery,
    # pprintAlgebra
)
from rdflib.plugins.sparql.parser import parseQuery

# from rdflib.plugins.sparql.parserutils import CompValue

from tqdm import tqdm
from concurrent.futures import ProcessPoolExecutor


# Module-level so it can run in worker processes. rdflib's SPARQL parser (pyparsing)
# is not thread-safe, so queries are parsed in separate processes, not threads.
def parse_sparql_query(query):
    try:
        # silence the print statements. issue raised on github
        # temp_stdout = open(os.devnull, "w")
        # stdout = sys.stdout

        parsed = parseQuery(query)
        algebra = translateQuery(parsed)

        # pprintAlgebra(algebra)
        translated = translateAlgebra(algebra)

        # sys.stdout = stdout

        # return query, algebra, translated
        return query, translated, "success"
    except Exception as e:
        return query, "", f"error {e}"


class SparqlAnalysis:
    def __init__(self, data_folder=None):
        self.df = None
        self.df_agg = None
        self.setPaths(data_folder)

    def setPaths(self, data_folder=None):
        # precedence: explicit argument, then DATA_FOLDER env variable, then ./data
        self.data_folder = data_folder or os.environ.get("DATA_FOLDER") or "./data"
        os.makedirs(self.data_folder, exist_ok=True)

        self.df_pkl_filename = f"{self.data_folder}/bio2rdf-sparql-log.df.pkl"
        self.df_agg_pkl_filename = f"{self.data_folder}/bio2rdf-sparql-log-agg.df.pkl"
        self.df_results_pkl_filename = f"{self.data_folder}/bio2rdf-sparql-log-results.df.pkl"
        self.df_results_csv_filename = f"{self.data_folder}/bio2rdf-sparql-log-results.csv"

    def downloadRemoteFile(self, remote_file_path, local_filename, md5=None):
        """Download to local_filename, verifying the MD5 checksum if given."""
        try:
            os.makedirs(os.path.dirname(local_filename) or ".", exist_ok=True)
            digest = hashlib.md5()
            with requests.get(remote_file_path, stream=True, timeout=60) as r:
                r.raise_for_status()
                with open(local_filename + ".part", "wb") as f:
                    for block in r.iter_content(chunk_size=1 << 20):
                        f.write(block)
                        digest.update(block)
            if md5 and digest.hexdigest() != md5:
                raise ValueError(f"checksum mismatch: got {digest.hexdigest()}, expected {md5}")
            os.replace(local_filename + ".part", local_filename)
            print(f"Downloaded {remote_file_path} to {local_filename}")
            return True
        except Exception as e:
            print(f"Error downloading {remote_file_path}: {e}")
            return False

    def getBio2RDFLogs(self):
        # Bio2RDF SPARQL query logs, 2019-01 to 2021-07, cleaned of spam and attack probes.
        # Zenodo record: https://doi.org/10.5281/zenodo.25190645
        filename = "bio2rdf_sparql_logs_01-2019_to_07-2021.cleaned.csv.gz"
        remote_file_path = f"https://zenodo.org/records/25190645/files/{filename}?download=1"
        md5 = "af45c9906c2355d944c1b51e041723a9"

        if os.path.exists(self.df_pkl_filename) is True:
            self.df = pd.read_pickle(self.df_pkl_filename)
            return True

        local_file = f"{self.data_folder}/{filename}"
        if not os.path.exists(local_file):
            print(f"Downloading {remote_file_path}")
            if self.downloadRemoteFile(remote_file_path, local_file, md5) is not True:
                return False

        # read the gzipped CSV (header: query, domain, agent, timestamp) into a dataframe
        self.df = pd.read_csv(local_file, dtype=str, keep_default_na=False)

        # save as DF
        self.df.to_pickle(self.df_pkl_filename)
        print(f"saved {filename} as {self.df_pkl_filename}")
        return True

    def filter4SPARQLKeywords(self, text):
        keywords = ["select", "insert", "construct", "ask"]
        t = text.lower()
        for keyword in keywords:
            if t.find(keyword) != -1:
                return t
        return ""

    # HTTP parameters that were incorrectly included in the logged query text
    HTTP_PARAMS = [
        "&format",
        "&timeout",
        "&debug",
        "&run",
        "&maxrows",
        "&infer",
        "&output",
        "&results",
        "&default-graph-uri",
    ]
    HTTP_PARAMS_RE = "(" + "|".join(re.escape(p) for p in HTTP_PARAMS) + ").*"

    def removeHTTPparams(self, text):
        # Remove the first HTTP parameter and everything after it on the same line
        return re.sub(self.HTTP_PARAMS_RE, "", text)

    def aggregateQueries(self):
        # aggregate the queries and get their frequency
        if os.path.exists(self.df_agg_pkl_filename) is True:
            self.df_agg = pd.read_pickle(self.df_agg_pkl_filename)
            return True

        # vectorised equivalent of removeHTTPparams over the whole column
        self.df["query"] = self.df["query"].str.replace(self.HTTP_PARAMS_RE, "", regex=True)

        self.df_agg = self.df.groupby("query", as_index=False).size()

        self.df_agg.to_pickle(self.df_agg_pkl_filename)
        print(f"saved aggregate as {self.df_agg_pkl_filename}")

        return True

    def process_all_queries(self, limit=None, num_workers=16):
        if self.df_agg is None:
            if os.path.exists(self.df_agg_pkl_filename) is True:
                self.df_agg = pd.read_pickle(self.df_agg_pkl_filename)

        df = self.df_agg if limit is None else self.df_agg[:limit]

        queries = df["query"].values.tolist()
        print(f"parsing {len(queries)} queries with {num_workers} workers")

        # Parse the queries in parallel worker processes
        with ProcessPoolExecutor(max_workers=num_workers) as executor:
            results = list(
                tqdm(
                    executor.map(parse_sparql_query, queries, chunksize=64),
                    total=len(queries),
                    desc="Processing queries",
                )
            )

        df = pd.DataFrame(results, columns=["query", "translated", "status"])
        df.to_csv(self.df_results_csv_filename, index=False)
        df.to_pickle(self.df_results_pkl_filename)
        n_ok = (df["status"] == "success").sum()
        print(f"parsed {n_ok}/{len(df)} queries; saved {self.df_results_csv_filename}")

        return True


if __name__ == "__main__":
    project = "sparql-logs"
    load_dotenv()

    t_init = time.perf_counter()
    argParser = argparse.ArgumentParser(
        prog="SPARQL Log Analysis Tool",
        description="For the analysis of SPARQL logs",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    argParser.add_argument(
        "-w", "--dir", default=None, help="Data directory (default: $DATA_FOLDER, or ./data)"
    )
    argParser.add_argument(
        "-n", "--limit", type=int, default=None, help="Only parse the first N distinct queries (for testing)"
    )
    argParser.add_argument(
        "-j", "--workers", type=int, default=16, help="Number of parallel workers"
    )
    args = argParser.parse_args()

    s = SparqlAnalysis(args.dir)
    if not s.getBio2RDFLogs():
        raise SystemExit(1)
    s.aggregateQueries()
    print(f"loaded {len(s.df_agg)} distinct queries")
    s.process_all_queries(limit=args.limit, num_workers=args.workers)

    elapsed = time.perf_counter() - t_init
    print(f"{__file__} executed in {elapsed:0.2f} seconds.")
