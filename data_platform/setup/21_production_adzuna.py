"""Production control tables and dictionary version 2 for the Adzuna scope. PROPOSED - NOT APPLIED.

    python 21_production_adzuna.py            # offline: print the statements, change nothing
    python 21_production_adzuna.py --apply    # needs a Spark session and the owner's approval

The control tables of the test environment (scripts 16, 17, 19 and 20) are the only definition;
this script derives the production tables from them. Scripts 01 to 14 must be applied before.
It enables nothing: the source stays disabled, every right PENDING and the request limit unknown.
"""
import importlib.util
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1]))

from data_platform.shared.sql_utils import split_statements  # noqa: E402

CONTROL = ("16_gold_test_ownership.sql", "17_orchestration_test.sql", "19_publication_test.sql",
           "20_operational_health_test.sql")
LEDGER = """CREATE TABLE IF NOT EXISTS joblens.metadata.source_requests (
  request_id STRING NOT NULL COMMENT 'One request that was sent, or was about to be sent.',
  fetch_id STRING NOT NULL COMMENT 'One search over all pages.',
  source_id STRING NOT NULL,
  scope_id STRING NOT NULL,
  logical_date STRING NOT NULL COMMENT 'The night the search belongs to.',
  page INT NOT NULL,
  outcome STRING NOT NULL COMMENT 'SENT (written first, counts as used), OK or FAILED.',
  sent_at TIMESTAMP NOT NULL,
  answered_at TIMESTAMP,
  http_status INT COMMENT '0 = no answer arrived.',
  reported_total BIGINT,
  body STRING COMMENT 'The postings of this page as JSON. Never an address or a key.'
) USING DELTA"""


def statements():
    found = []
    for name in CONTROL:
        text = (HERE / name).read_text(encoding="utf-8")
        text = text.replace("joblens.test.metadata_", "joblens.metadata.").replace(
            "joblens.test.operational_health", "joblens.metadata.operational_health")
        found += split_statements(text)
    found.append(LEDGER)
    if any("joblens.test" in statement for statement in found):
        raise RuntimeError("a statement still names the test environment")
    return found


def seeds():
    """Script 05 with its JSON files of version 2. The skills are those of version 1."""
    spec = importlib.util.spec_from_file_location("jl_seed", HERE / "05_seed_metadata.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    load = module._load_json
    module._load_json = lambda name: (load("role_aliases_v2.json") if name == "role_aliases.json"
                                      else {**load(name), "dictionary_version": 2})
    return module.seed_role_aliases, module.seed_skill_dictionary


def apply(spark):
    for statement in statements():
        try:
            spark.sql(statement)
        except Exception as failure:
            if "DELTA_CONSTRAINT_ALREADY_EXISTS" not in str(failure):
                raise
    for seed in seeds():
        print(seed("production"))


if __name__ == "__main__":
    if sys.argv[1:] == ["--apply"]:
        from pyspark.sql import SparkSession
        apply(SparkSession.builder.getOrCreate())
    elif not sys.argv[1:]:
        print(";\n\n".join(statements()) + ";")
    else:
        raise SystemExit(__doc__)
