#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p datasets/raw/bgl
curl -fL --retry 3 --max-time 120 \
  https://raw.githubusercontent.com/logpai/loghub/master/BGL/BGL_2k.log \
  -o datasets/raw/bgl/BGL_2k.log.part
python3 - <<'PY'
import hashlib,json
from pathlib import Path
m=json.loads(Path('datasets/bgl-sample.manifest.json').read_text())
p=Path(m['local_path']+'.part')
if hashlib.sha256(p.read_bytes()).hexdigest()!=m['sha256']:
    raise SystemExit('Checksum mismatch: upstream changed; inspect before updating the manifest.')
p.replace(m['local_path'])
print('Verified BGL sample: 2000 records')
PY
