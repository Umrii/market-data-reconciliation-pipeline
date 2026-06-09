"""Enable `python -m ingestion` (and `uv run python -m ingestion`)."""
from ingestion.run import main

if __name__ == "__main__":
    raise SystemExit(main())
