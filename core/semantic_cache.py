import hashlib
import json
import os
from typing import Any, Optional

class SemanticCache:
    def __init__(self, cache_path: str = "semantic_cache.json"):
        self.cache_path = cache_path
        self._cache = self._load_cache()

    def _load_cache(self) -> dict:
        if os.path.exists(self.cache_path):
            with open(self.cache_path, "r") as f:
                try:
                    return json.load(f)
                except Exception:
                    return {}
        return {}

    def _save_cache(self):
        with open(self.cache_path, "w") as f:
            json.dump(self._cache, f, indent=2)

    def _make_key(self, user_query: str, schema: str) -> str:
        # Use a hash of the query and schema for semantic uniqueness
        key_str = user_query.strip().lower() + "|" + schema.strip().lower()
        return hashlib.sha256(key_str.encode()).hexdigest()

    def get(self, user_query: str, schema: str) -> Optional[Any]:
        key = self._make_key(user_query, schema)
        return self._cache.get(key)

    def set(self, user_query: str, schema: str, value: Any):
        key = self._make_key(user_query, schema)
        self._cache[key] = value
        self._save_cache()
