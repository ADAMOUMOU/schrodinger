from __future__ import annotations
from dataclasses import dataclass
from pathlib import Path
from typing import Optional
import fnmatch
import re
import yaml


@dataclass
class RouteResult:
    dataset: str
    target_index: str
    schema_path: Optional[Path]


@dataclass
class RoutingRule:
    pattern: str
    dataset: str
    target_index: Optional[str]   # None → hérite du schema YAML
    schema_path: Optional[Path]


class Router:

    def __init__(
        self,
        routing_path: Optional[Path] = None,
        schema_dir: Optional[Path] = None,
        fallback_index: Optional[str] = None,
        cli_schema: Optional[Path] = None,
        cli_index: Optional[str] = None,
    ) -> None:
        self.rules: list[RoutingRule] = []
        self.fallback_index = fallback_index
        self.schema_dir = schema_dir
        self.cli_schema = cli_schema
        self.cli_index = cli_index

        if routing_path and routing_path.exists():
            self._load_routing(routing_path)

    def _load_routing(self, path: Path) -> None:
        with open(path, encoding="utf-8") as f:
            raw = yaml.safe_load(f)

        self.fallback_index = raw.get("fallback_index", self.fallback_index)

        for rule in raw.get("rules", []):
            schema_path = None
            if rule.get("dataset") and self.schema_dir:
                candidate = self.schema_dir / f"{rule['dataset']}.yaml"
                if candidate.exists():
                    schema_path = candidate

            self.rules.append(RoutingRule(
                pattern=rule["pattern"],
                dataset=rule.get("dataset", "unknown"),
                target_index=rule.get("target_index"),
                schema_path=schema_path,
            ))

    def resolve(self, file_path: Path, display_path: str) -> RouteResult:
        """
        Résout l'index ES et le schema pour un fichier donné.
        Priorité : CLI > routing.yaml > schema YAML > fallback > erreur
        """
        # ── Priorité 1 : CLI --schema + --index ───────────────────────
        if self.cli_schema:
            schema = _load_schema_meta(self.cli_schema)
            index = (
                self.cli_index
                or schema.get("target_index")
                or self.fallback_index
            )
            if not index:
                raise NoIndexResolved(display_path)
            return RouteResult(
                dataset=schema.get("dataset", "unknown"),
                target_index=index,
                schema_path=self.cli_schema,
            )

        # ── Priorité 2 : règles du routing.yaml ───────────────────────
        for rule in self.rules:
            if _match(display_path, rule.pattern) or _match(str(file_path), rule.pattern):
                index = rule.target_index

                # résolution du template ({stem}, {parent}...)
                if index:
                    index = _render_template(index, file_path)
                else:
                    # pas d'index dans la règle → cherche dans le schema
                    if rule.schema_path:
                        meta = _load_schema_meta(rule.schema_path)
                        index = meta.get("target_index")

                index = index or self.fallback_index

                if not index:
                    raise NoIndexResolved(display_path)

                return RouteResult(
                    dataset=rule.dataset,
                    target_index=index,
                    schema_path=rule.schema_path,
                )

        # ── Priorité 3 : schema dans .schrod/ auto-détecté ────────────
        if self.schema_dir:
            for schema_file in sorted(self.schema_dir.glob("*.yaml")):
                meta = _load_schema_meta(schema_file)
                index = meta.get("target_index") or self.fallback_index
                if index:
                    return RouteResult(
                        dataset=meta.get("dataset", "unknown"),
                        target_index=index,
                        schema_path=schema_file,
                    )

        # ── Priorité 4 : fallback global ──────────────────────────────
        if self.fallback_index:
            return RouteResult(
                dataset="unknown",
                target_index=self.fallback_index,
                schema_path=None,
            )

        raise NoIndexResolved(display_path)


class NoIndexResolved(Exception):
    def __init__(self, path: str) -> None:
        super().__init__(
            f"Impossible de déterminer l'index ES pour : {path}\n"
            "Vérifie ton routing.yaml ou ajoute --index-fallback."
        )


# ── Helpers ───────────────────────────────────────────────────────────────

def _match(path: str, pattern: str) -> bool:
    """Glob match insensible à la casse, supporte ** ."""
    return fnmatch.fnmatch(path, pattern) or fnmatch.fnmatch(path.lower(), pattern.lower())


def _render_template(template: str, path: Path) -> str:
    """Remplace {stem}, {parent}, {ext}, {dataset} dans un nom d'index."""
    stem = path.stem
    # retire la double extension (.csv.gz → stem = dump.csv → stem final = dump)
    if "." in stem:
        stem = stem.rsplit(".", 1)[0]

    return template.format(
        stem=stem,
        parent=path.parent.name,
        ext=path.suffix.lstrip("."),
        name=path.name,
    )


def _load_schema_meta(schema_path: Path) -> dict:
    """Charge seulement dataset + target_index du YAML (rapide)."""
    try:
        with open(schema_path, encoding="utf-8") as f:
            raw = yaml.safe_load(f)
        return raw or {}
    except Exception:
        return {}
