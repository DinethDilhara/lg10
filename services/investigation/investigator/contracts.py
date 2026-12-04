import json
import os
from pathlib import Path
from functools import lru_cache
from jsonschema import Draft202012Validator, FormatChecker

@lru_cache
def validator(name):
    root = Path(os.environ['CONTRACTS_DIR']) if os.getenv('CONTRACTS_DIR') else Path(__file__).resolve().parents[3] / 'packages/contracts/v1'
    return Draft202012Validator(json.loads((root / f'{name}.schema.json').read_text()), format_checker=FormatChecker())

def validate(name, value):
    validator(name).validate(value)
    return value