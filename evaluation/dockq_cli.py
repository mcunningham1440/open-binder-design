"""Pinned DockQ CLI with NumPy-scalar JSON export; scoring is unchanged."""
import json

import numpy as np


def main():
    from DockQ.DockQ import main as dockq_main

    original_default = json.JSONEncoder.default

    def scalar_default(self, value):
        if isinstance(value, np.generic):
            return value.item()
        return original_default(self, value)

    json.JSONEncoder.default = scalar_default
    try:
        dockq_main()
    finally:
        json.JSONEncoder.default = original_default


if __name__ == '__main__':
    main()
