# Copyright (c) 2026 Airbyte, Inc., all rights reserved.

import os


# Required for the declarative source to load the custom components in components.py
os.environ.setdefault("AIRBYTE_ENABLE_UNSAFE_CODE", "true")
