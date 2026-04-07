from __future__ import annotations

import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Optional

import click
from rich.console import Console
from rich.progress import (
    Progress, SpinnerColumn, BarColumn,
    TextColumn, TimeElapsedColumn, TaskID,
)
from rich.table import Table
from rich.prompt import Confirm

from pipeline.config import load_config, AppConfig
from pipeline.discovery import discover, FileEntry
from pipeline.source_registry import SourceRegistry
from pipeline.detectors import detect
from pipeline.readers import get_reader
from pipeline.mapper import load_schema, Mapper, build_es_mapping, Schema
from pipeline.deduplicator import Deduplicator
from pipeline.validator import Validator
from pipeline.indexer import Indexer
from pipeline.routing import Router, NoIndexResolved
from pipeline import dryrun
from pipeline.dryrun import run as run_dryrun
from pipeline.configure import interactive_configure

from pipeline.dryrun import DryRunResult
from pipeline.configure import interactive_configure


console = Console()


@click.group()
def cli():
    """Schrodinger Ingester — pipeline d'ingestion vers Elasticsearch."""
    pass


@cli.command("dry-run")
@click.argument("data_path", type=click.Path(exists=True, file_okay=False, path_type=Path))
@click.option("--config", "config_path", type=click.Path(path_type=Path), default=None)
@click.option(
    "--cross-match/--no-cross-match",
    default=True,
    help="Detect semantically similar columns across files (default: on).",
)
def cmd_dryrun(data_path: Path, config_path: Optional[Path], cross_match: bool):
    console.rule("[bold]schrodinger — dry-run[/bold]")
    console.print(f"analyzing [cyan]{data_path}[/cyan]...\n")

    entries = list(discover(data_path))
    if not entries:
        console.print("[red]nothing found.[/red]")
        raise SystemExit(1)

    analyses = []
    errors = []

    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        TextColumn("{task.completed}/{task.total}"),
        TimeElapsedColumn(),
        console=console,
    ) as progress:
        task = progress.add_task("file analysis", total=len(entries))

        for entry in entries:
            try:
                analysis = dryrun._analyse_entry(entry, data_path=data_path)
                analyses.append(analysis)
            except Exception as e:
                errors.append((entry, str(e)))
            finally:
                progress.advance(task)

    if errors:
        console.print(f"[yellow]⚠ {len(errors)} file(s) ignored :[/yellow]")
        for entry, err in errors:
            console.print(f"   [dim]{entry.display_path}[/dim] — {err}")
        console.print()

    groups = dryrun._group_by_structure(analyses)
    if not groups:
        console.print("[red]nothing found.[/red]")
        raise SystemExit(1)

    generated: list[Path] = []

    for group in groups:
        ref = group[0]
        yaml_path = dryrun.generate_yaml(group, data_path)
        generated.append(yaml_path)

        console.print(
            f"[green]✓[/green] {len(group)} file(s) → "
            f"[cyan]{yaml_path.relative_to(data_path)}[/cyan]"
        )
        _print_columns_summary(ref)

    console.print()
    console.print(
        f"[bold]{len(generated)} schema(s) generated in[/bold] "
        f"[cyan]{data_path / '.schrod'}[/cyan]"
    )
    console.print()
    console.print("Next steps:")
    console.print("  1. verify or adjust raw_parser if proposed")
    console.print("  2. complete dataset / target_index / dedup_fields")
    console.print("  3. rerun dry-run if you modify raw_parser")
    console.print(f"  4. run: [bold]python3 -m pipeline ingest {data_path}[/bold]")

    result = DryRunResult(
        data_path=data_path,
        groups=groups,
        errors=errors,
    )

    console.print()
    if Confirm.ask("start interactive configuration?", default=True):
        interactive_configure(result, data_path, cross_match=cross_match)


def _print_columns_summary(analysis: dryrun.FileAnalysis) -> None:
    table = Table(show_header=True, header_style="bold dim", box=None, padding=(0, 2))
    table.add_column("source column", style="cyan")
    table.add_column("inferred type")
    table.add_column("semantic")
    table.add_column("examples", style="dim")

    for col in analysis.columns[:12]:
        semantic = (
            f"[green]{col.inferred_semantic}[/green] ({col.semantic_confidence:.0%})"
            if col.inferred_semantic else "[dim]—[/dim]"
        )
        samples = ", ".join(str(v)[:20] for v in col.sample_values[:2])
        table.add_row(col.name, col.inferred_type, semantic, samples)

    if len(analysis.columns) > 12:
        table.add_row(f"[dim]... +{len(analysis.columns) - 12} colonnes[/dim]", "", "", "")

    console.print(table)
    console.print()


@cli.command("ingest")
@click.argument("data_path", type=click.Path(exists=True, file_okay=False, path_type=Path))
@click.option("--schema", "schema_path", type=click.Path(path_type=Path), default=None)
@click.option("--routing", "routing_path", type=click.Path(path_type=Path), default=None)
@click.option("--index-fallback", "index_fallback", default=None)
@click.option("--config", "config_path", type=click.Path(path_type=Path), default=None)
@click.option("--workers", default=None, type=int)
@click.option("--chunk-size", "chunk_size", default=None, type=int)
def cmd_ingest(
    data_path: Path,
    schema_path: Optional[Path],
    routing_path: Optional[Path],
    index_fallback: Optional[str],
    config_path: Optional[Path],
    workers: Optional[int],
    chunk_size: Optional[int],
):
    console.rule("[bold]schrodinger — ingest[/bold]")

    cfg = load_config(config_path)

    schrod_dir = data_path / ".schrod"
    router = Router(
        routing_path=routing_path,
        schema_dir=schrod_dir if schrod_dir.exists() else None,
        fallback_index=index_fallback,
        cli_schema=schema_path,
    )

    entries = list(discover(data_path))
    if not entries:
        console.print("[red]no files found.[/red]")
        sys.exit(1)

    console.print(f"[cyan]{len(entries)}[/cyan] file(s) detected\n")

    registry = SourceRegistry(cfg.get_client())
    total_stats = {"indexed": 0, "failed": 0, "dupes": 0, "skipped": 0}

    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        TextColumn("{task.completed}/{task.total}"),
        TimeElapsedColumn(),
        console=console,
    ) as progress:
        overall = progress.add_task("Total", total=len(entries))

        resolved = []
        for entry in entries:
            try:
                route = router.resolve(entry.path, entry.display_path)
                schema = load_schema(route.schema_path, cfg.defaults.null_values) if route.schema_path else None
                resolved.append((entry, route, schema))
            except NoIndexResolved as e:
                console.print(f"[red]✗[/red] {e}")
                total_stats["skipped"] += 1
                progress.advance(overall)
            except ValueError as e:
                console.print(f"[red]invalid schema :[/red] {e}")
                total_stats["skipped"] += 1
                progress.advance(overall)

        if not resolved:
            console.print("[red]no exploitable files found after schema resolution.[/red]")
            raise SystemExit(1)

        first_schema = resolved[0][2]
        mode = (first_schema.performance_mode if first_schema else cfg.defaults.mode)
        n_workers = workers or (first_schema.workers if first_schema else cfg.defaults.workers)

        if mode == "file" and n_workers > 1:
            _ingest_parallel(
                resolved, cfg, registry, progress, overall,
                total_stats, n_workers, chunk_size,
            )
        else:
            for entry, route, schema in resolved:
                _ingest_one(
                    entry, route, schema, cfg, registry,
                    progress, overall, total_stats, chunk_size,
                )

    _print_final_stats(total_stats, len(entries))

@cli.command("configure")
@click.argument("data_path", type=click.Path(exists=True, path_type=Path))
@click.option(
    "--cross-match/--no-cross-match",
    default=True,
    help="Detect semantically similar columns across files (default: on).",
)
def cmd_configure(data_path: Path, cross_match: bool):
    """Configure interactivement les YAML après dry-run."""
    result = run_dryrun(data_path, interactive=False)
    interactive_configure(result, data_path, cross_match=cross_match)



def _ingest_parallel(resolved, cfg, registry, progress, overall, total_stats, n_workers, chunk_size):
    with ThreadPoolExecutor(max_workers=n_workers) as pool:
        futures = {
            pool.submit(
                _ingest_one,
                entry, route, schema, cfg, registry,
                progress, overall, total_stats, chunk_size,
            ): entry
            for entry, route, schema in resolved
        }
        for future in as_completed(futures):
            try:
                future.result()
            except Exception as e:
                entry = futures[future]
                console.print(f"[red]unexpected error[/red] {entry.display_path} — {e}")


def _ingest_one(
    entry: FileEntry,
    route,
    schema: Optional[Schema],
    cfg: AppConfig,
    registry: SourceRegistry,
    progress: Progress,
    overall_task: TaskID,
    total_stats: dict,
    override_chunk_size: Optional[int],
) -> None:
    es = cfg.get_client()
    short_name = entry.display_path.split("/")[-1][:40]
    task = progress.add_task(f"[dim]{short_name}[/dim]", total=None)

    file_obj = entry.open()
    try:
        profile = detect(entry.path, file_obj)
    finally:
        try:
            file_obj.close()
        except Exception:
            pass

    if schema:
        if schema.encoding:
            profile.encoding = schema.encoding
        if schema.delimiter:
            profile.delimiter = schema.delimiter
        if schema.has_header is False:
            profile.has_header = False

    size_bytes = entry.path.stat().st_size if entry.path.exists() else 0

    source_id, already_done = registry.register(
        path=str(entry.path),
        filename=entry.real_name,
        fmt=profile.format,
        encoding=profile.encoding,
        encoding_confidence=profile.encoding_confidence,
        size_bytes=size_bytes,
        dataset=route.dataset,
        target_index=route.target_index,
        archive_path=str(entry.archive_path) if entry.archive_path else None,
        inner_path=entry.inner_path,
    )

    if already_done:
        console.print(f"[dim]skip[/dim] {short_name} (already ingested)")
        total_stats["skipped"] += 1
        progress.advance(overall_task)
        progress.remove_task(task)
        return

    chunk_size = override_chunk_size or (schema.chunk_size if schema else cfg.defaults.chunk_size)
    indexer = Indexer(
        es=es,
        target_index=route.target_index,
        workers=1,
        bulk_size=schema.bulk_size if schema else cfg.defaults.bulk_size,
    )

    if schema:
        mapping = build_es_mapping(schema)
        indexer.ensure_data_index(mapping)

    mapper = Mapper(schema) if schema else None
    deduplicator = Deduplicator(schema.dedup_fields if schema else [])
    validator = Validator(schema) if (schema and schema.validation_enabled) else None

    offset = registry.get_offset(source_id)
    reader = get_reader(profile, chunk_size=chunk_size)
    record_count = offset

    try:
        file_obj = entry.open()
        for chunk in reader.iter_chunks(file_obj, offset=offset):
            if mapper:
                mapped = []
                for record in chunk:
                    result = mapper.transform(record)
                    if result is not None:
                        mapped.append(result)
                    else:
                        indexer.send_errors([{
                            "source_id": source_id,
                            "stage": "mapping",
                            "raw_record": record,
                            "line_number": record.get("_line"),
                        }])
            else:
                mapped = chunk

            deduped, dupes = deduplicator.process_batch(mapped)
            total_stats["dupes"] += dupes

            if validator:
                valid, errors = validator.validate_batch(deduped, source_id)
                indexer.send_errors(errors)
            else:
                valid = deduped

            ok, failed = indexer.index_batch(valid, source_id)
            total_stats["indexed"] += ok
            total_stats["failed"] += failed

            record_count += len(chunk)
            registry.checkpoint(source_id, record_count, record_count)
            progress.update(task, advance=len(chunk))

        registry.mark_done(source_id, record_count)
        deduplicator.reset()

    except Exception as e:
        registry.mark_error(source_id, str(e))
        console.print(f"[red]✗[/red] {short_name} — {e}")
    finally:
        try:
            file_obj.close()
        except Exception:
            pass
        progress.advance(overall_task)
        progress.remove_task(task)


def _print_final_stats(stats: dict, total_files: int) -> None:
    console.print()
    console.rule("[bold]summary[/bold]")
    table = Table(show_header=False, box=None, padding=(0, 3))
    table.add_row("files processed", f"[cyan]{total_files}[/cyan]")
    table.add_row("skipped (already done)", f"[dim]{stats['skipped']}[/dim]")
    table.add_row("documents indexed", f"[green]{stats['indexed']:,}[/green]")
    table.add_row("duplicates removed", f"[yellow]{stats['dupes']:,}[/yellow]")
    table.add_row("indexing failures", f"[red]{stats['failed']:,}[/red]")
    console.print(table)
    console.print()


def main():
    cli()


if __name__ == "__main__":
    main()
