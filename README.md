# World Commander — persistent job toolkit

Local durable job snapshots, bounded scheduling, restart recovery, explicit context resolution, verifier callbacks and observational receipts. Mobile intent parsing validates input but does not execute it.

This public extract is not the private distributed runtime. Worker callbacks must independently enforce authority. A DONE state does not prove an independently verified outcome. Unknown effects stop automatic re-execution. No live worker, network listener or production credentials are included.

## Run
Python 3.11+ on Unix:
```sh
python -m pip install pytest
python -m pytest -q
```

Tests include runnable synthetic jobs. MIT.
