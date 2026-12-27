#!/usr/bin/env bash
set -euo pipefail
python3 -m unittest test_helpers
python3 -m pip wheel --no-deps -w "$OUT" .
