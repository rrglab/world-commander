# World Commander agent entry point

Start with [README.md](README.md). This public toolkit manages local durable jobs; it is not a distributed execution service.

- `universal.py`: job state, context resolution, scheduling, retries and recovery.
- `job_observability.py`: progress evidence and observational receipts.
- `mobile_control_contract.py`: validates intent input but does not execute it.
- `tests/`: synthetic local examples and regression checks.

Use Python 3.11+ on Unix. Set up an isolated environment, install pytest, and run `python -m pytest -q`. Use a test-output directory outside the checkout. Report the exact revision, test count, skips and failures. Worker callbacks must enforce authority themselves. A DONE state is not independent evidence of a verified outcome. Do not include local endpoints, credentials, deployment data or private research.
