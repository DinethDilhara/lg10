import json
import os
from pathlib import Path
from jsonschema import Draft202012Validator, FormatChecker

ROOT = Path(os.environ["CONTRACTS_DIR"]) if "CONTRACTS_DIR" in os.environ else Path(__file__).resolve().parents[3] / "packages/contracts/v1"
VALIDATORS = {}
for name in ("log", "anomaly"):
    schema = json.loads((ROOT / f"{name}.schema.json").read_text())
    Draft202012Validator.check_schema(schema)
    VALIDATORS[name] = Draft202012Validator(schema, format_checker=FormatChecker())

def validate(name, value):
    VALIDATORS[name].validate(value)
    return value
