from __future__ import annotations
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional
import yaml
from elasticsearch import Elasticsearch

CONFIG_FILENAME = "config.yaml"


@dataclass
class ESConfig:
    url: str
    user: str
    password: str
    verify_certs: bool
    timeout: int


@dataclass
class Defaults:
    mode: str
    workers: int
    chunk_size: int
    bulk_size: int
    null_values: set[str]


@dataclass
class AppConfig:
    es: ESConfig
    defaults: Defaults
    _client: Optional[Elasticsearch] = field(default=None, repr=False)

    def get_client(self) -> Elasticsearch:
        if self._client is None:
            self._client = Elasticsearch(
                self.es.url,
                basic_auth=(self.es.user, self.es.password),
                verify_certs=self.es.verify_certs,
                request_timeout=self.es.timeout,
            )
        return self._client


def load_config(path: Optional[Path] = None) -> AppConfig:
    if path is None:
        path = Path.cwd() / CONFIG_FILENAME
        if not path.exists():
            fallback_path = Path(__file__).resolve().parent.parent / CONFIG_FILENAME
            if fallback_path.exists():
                path = fallback_path

    if not path.exists():
        raise FileNotFoundError(
            f"config.yaml not found : {path}\n"
            "Creates a config.yaml at the root of the project (see example in the docs)."
        )

    with open(path, encoding="utf-8") as f:
        raw = yaml.safe_load(f)

    es_raw = raw["elasticsearch"]
    es_cfg = ESConfig(
        url=es_raw["url"],
        user=es_raw["basic_auth"]["user"],
        password=es_raw["basic_auth"]["password"],
        verify_certs=es_raw.get("verify_certs", True),
        timeout=es_raw.get("timeout", 60),
    )

    def_raw = raw.get("defaults", {})
    defaults = Defaults(
        mode=def_raw.get("mode", "file"),
        workers=def_raw.get("workers", 4),
        chunk_size=def_raw.get("chunk_size", 8000),
        bulk_size=def_raw.get("bulk_size", 500),
        null_values=set(def_raw.get("null_values", ["", "null", "none", "n/a", "-"])),
    )

    return AppConfig(es=es_cfg, defaults=defaults)
