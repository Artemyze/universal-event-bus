#!/usr/bin/env python3
"""Simple test runner that bypasses import issues"""

import sys
import os
import pytest

# Добавляем текущую директорию в путь
sys.path.insert(0, os.path.dirname(__file__))

# Запускаем тесты
if __name__ == "__main__":
    sys.exit(pytest.main([
        "tests/",
        "-v",
        "--asyncio-mode=auto",
        "--import-mode=importlib"
    ]))