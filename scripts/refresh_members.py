#!/usr/bin/env python3
"""Refresh Oireachtas members cache from the API. Run from repo root: python scripts/refresh_members.py"""
import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from reference_members import load_or_refresh, main
if __name__ == "__main__":
    sys.argv = [sys.argv[0], "refresh"]
    main()
