"""Module execution entrypoint (`py -3.14 -m lakectl ...`)."""

from __future__ import annotations

from lakectl.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
