import argparse
import os
import re
import shutil
import time
from dotenv import load_dotenv

import pandas as pd
import swifter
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

    def downloadRemoteFile(self, remote_file_path, local_folder, local_file_name):
        try:
            os.makedirs(local_folder, exist_ok=True)
            try:
                with requests.get(remote_file_path, stream=True) as r:
                    local_filename = f"{local_folder}/{local_file_name}"
                    with open(local_filename, "wb") as f:
                        shutil.copyfileobj(r.raw, f)
                    print(f"Downloaded {remote_file_path} to {local_filename}")
            except requests.exceptions.RequestException as e:
                r.raise_for_status()
                raise SystemExit(e)
            return True
        except Exception:
            print(f"Error in downloading {remote_file_path}")
            return False

    def getBio2RDFLogs(self):
        filename = "bio2rdf_sparql_logs_processed_01-2019_to_07-2021.csv"
        remote_file_path = f"https://download.dumontierlab.com/bio2rdf/logs/{filename}"

        if os.path.exists(self.df_pkl_filename) is True:
            self.df = pd.read_pickle(self.df_pkl_filename)
            return True

        print(f"Downloading {remote_file_path}")
        if (
            self.downloadRemoteFile(remote_file_path, self.data_folder, filename)
            is not True
        ):
            return False

        # read CSV into dataframe
        local_file = f"{self.data_folder}/{filename}"
        self.df = pd.read_csv(local_file, lineterminator="\n", dtype=str)
        self.df.columns = ["query", "domain", "agent", "timestamp"]

        # save as DF
        self.df.to_pickle(self.df_pkl_filename)
        print(f"saved {filename} as {self.df_pkl_filename}")

    def filter4SPARQLKeywords(self, text):
        keywords = ["select", "insert", "construct", "ask"]
        t = text.lower()
        for keyword in keywords:
            if t.find(keyword) != -1:
                return t
        return ""

    def removeHTTPparams(self, text):
        # remove the HTTP parameters that are incorrectly included from the source data file
        params = [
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

        # Regular expression to find any of the keywords in the query
        regex = "|".join(re.escape(param) for param in params)

        # Remove the matched part of the query and everything after it
        result = re.sub(rf"({regex}).*", "", text)
        return result

    def aggregateQueries(self):
        # aggregate the queries and get their frequency
        if os.path.exists(self.df_agg_pkl_filename) is True:
            self.df_agg = pd.read_pickle(self.df_agg_pkl_filename)
            return True

        tqdm.pandas()
        # self.df['query'] = self.df['query'].swifter.apply(self.filter4SPARQLKeywords)
        self.df["query"] = self.df["query"].swifter.apply(self.removeHTTPparams)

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
    s.getBio2RDFLogs()
    s.aggregateQueries()
    print(f"loaded {len(s.df_agg)} distinct queries")
    s.process_all_queries(limit=args.limit, num_workers=args.workers)

    elapsed = time.perf_counter() - t_init
    print(f"{__file__} executed in {elapsed:0.2f} seconds.")
