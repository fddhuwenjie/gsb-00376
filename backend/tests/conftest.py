"""Pytest configuration and shared fixtures for backend tests."""

import os
import sys

# Make the backend package importable as top-level modules (envelope, rga, ...).
sys.path.insert(0, os.path.dirname(__file__))
