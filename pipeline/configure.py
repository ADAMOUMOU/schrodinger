from __future__ import annotations

from pathlib import Path
from typing import List, Dict, Any, Optional
import yaml
from rich.console import Console
from rich.prompt import Prompt, Confirm
from rich.table import Table
from rich.panel import Panel
from rich.columns import Columns
from rich import print

from pipeline.dryrun import DryRunResult, generate_yaml


console = Console()


def interactive_configure(
    result: DryRunResult,
    data_path: Path,
    cross_match: bool = True,
):
    print(Panel.fit("[bold green] interactive configuration [/bold green]", padding=(1, 2)))
    print()

    _print_groups_summary(result.groups)
    defaults = _configure_defaults(result.data_path)

    configured = skipped = 0
    for group_idx, group in enumerate(result.groups):
        if _process_group(group, group_idx + 1, len(result.groups), defaults):
            configured += 1
        else:
            skipped += 1

    if cross_match:
        all_analyses = [a for group in result.groups for a in group]
        if len(all_analyses) > 1:
            _run_cross_matching(all_analyses, data_path)

    _print_final_summary(configured, skipped, len(result.groups))
    print(f"\n[bold green] configuration finished! [/bold green]")
    print(f"edited schemas: {data_path / '.schrod'}")
    print("\nnext steps:")
    print("  python3 -m pipeline ingest .")


def _run_cross_matching(analyses: list, data_path: Path) -> dict:
    from pipeline.semantic_matcher import cross_match_analyses, AUTO_THRESHOLD, AMBIG_THRESHOLD

    console.rule("[bold cyan]🔍 Semantic Cross-Matching[/bold cyan]")
    console.print(f"[dim]Comparing columns across {len(analyses)} file(s)…[/dim]")

    matches = cross_match_analyses(analyses)

    if not matches:
        console.print("[dim]No semantic links found between files.[/dim]\n")
        return {}

    auto_matches  = [m for m in matches if m.kind == "auto"]
    ambig_matches = [m for m in matches if m.kind == "ambiguous"]
    canonical: dict[tuple, str] = {}

    if auto_matches:
        console.print(
            f"\n[bold green]✓ {len(auto_matches)} automatic match(es)[/bold green] "
            f"[dim](≥ {AUTO_THRESHOLD:.0%})[/dim]\n"
        )
        tbl = Table(box=None, show_header=True, header_style="bold dim", padding=(0, 2))
        tbl.add_column("File A · Column")
        tbl.add_column("File B · Column")
        tbl.add_column("Score", justify="right")
        tbl.add_column("→ Target")

        for m in auto_matches:
            canonical[(m.file_a, m.col_a)] = m.suggested_name
            canonical[(m.file_b, m.col_b)] = m.suggested_name
            tbl.add_row(
                f"[cyan]{_short(m.file_a)}[/cyan] · {m.col_a}",
                f"[cyan]{_short(m.file_b)}[/cyan] · {m.col_b}",
                f"{m.score:.0%}",
                f"[green]{m.suggested_name}[/green]",
            )
        console.print(tbl)
        console.print()

    if ambig_matches:
        console.print(
            f"[bold yellow]? {len(ambig_matches)} ambiguous match(es)[/bold yellow] "
            f"[dim]({AMBIG_THRESHOLD:.0%}–{AUTO_THRESHOLD:.0%})[/dim]\n"
        )

        for idx, m in enumerate(ambig_matches, 1):
            _print_ambig_panel(m, idx, len(ambig_matches))
            default_name = (
                canonical.get((m.file_a, m.col_a))
                or canonical.get((m.file_b, m.col_b))
                or m.suggested_name
            )
            console.print("[dim](type a name, Enter to keep suggestion, or 'skip')[/dim]")
            answer = Prompt.ask("  Canonical target name", default=default_name).strip()

            if answer.lower() == "skip":
                console.print("  [dim]→ skipped[/dim]\n")
                continue

            canonical[(m.file_a, m.col_a)] = answer
            canonical[(m.file_b, m.col_b)] = answer
            console.print(f"  [green]→ target: {answer}[/green]\n")

    if canonical:
        _apply_canonical_targets(canonical, analyses, data_path)

    return {f"{fl}::{cn}": t for (fl, cn), t in canonical.items()}


def _print_ambig_panel(m, idx: int, total: int) -> None:
    sample_a = "  ".join(f'"{v}"' for v in m.sample_a[:4]) or "(no samples)"
    sample_b = "  ".join(f'"{v}"' for v in m.sample_b[:4]) or "(no samples)"
    sem_a = f"[italic]{m.semantic_a}[/italic]" if m.semantic_a else "[dim]unknown[/dim]"
    sem_b = f"[italic]{m.semantic_b}[/italic]" if m.semantic_b else "[dim]unknown[/dim]"

    col_a_text = f"[bold cyan]{_short(m.file_a)}[/bold cyan]\ncol : [yellow]{m.col_a}[/yellow]\nsemantic : {sem_a}\n[dim]{sample_a}[/dim]"
    col_b_text = f"[bold cyan]{_short(m.file_b)}[/bold cyan]\ncol : [yellow]{m.col_b}[/yellow]\nsemantic : {sem_b}\n[dim]{sample_b}[/dim]"

    console.print(Panel(
        Columns([col_a_text, "  ←→  ", col_b_text], equal=False),
        title=f"[yellow]? Ambiguous {idx}/{total}[/yellow]  score={m.score:.0%}",
        border_style="yellow",
        padding=(1, 2),
    ))


def _apply_canonical_targets(canonical: dict, analyses: list, data_path: Path) -> None:
    schrod_dir = data_path / ".schrod"
    if not schrod_dir.exists():
        return

    file_col_map: dict[str, dict[str, str]] = {}
    for (file_label, col_name), target in canonical.items():
        file_col_map.setdefault(file_label, {})[col_name] = target

    for analysis in analyses:
        overrides = file_col_map.get(analysis.entry.display_path)
        if not overrides:
            continue

        yaml_path = schrod_dir / f"{Path(analysis.entry.real_name).stem}.yaml"
        if not yaml_path.exists():
            continue

        try:
            with open(yaml_path, encoding="utf-8") as f:
                data = yaml.safe_load(f) or {}

            field_mapping = data.get("field_mapping") or {}
            changed = False
            for col_name, new_target in overrides.items():
                if col_name in field_mapping and field_mapping[col_name].get("target") != new_target:
                    field_mapping[col_name]["target"] = new_target
                    changed = True

            if changed:
                data["field_mapping"] = field_mapping
                with open(yaml_path, "w", encoding="utf-8") as f:
                    yaml.dump(data, f, allow_unicode=True, sort_keys=False, default_flow_style=False)
                console.print(f"[green]✓[/green] updated targets in [cyan]{yaml_path.name}[/cyan]")
        except Exception as e:
            console.print(f"[red]error updating {yaml_path.name}: {e}[/red]")

    console.print()


def _short(path_str: str, max_len: int = 30) -> str:
    return path_str if len(path_str) <= max_len else "…" + path_str[-(max_len - 1):]


def _print_groups_summary(groups: List[List[Any]]):
    table = Table(title="similar files", box=None)
    table.add_column("group", style="cyan")
    table.add_column("files")
    table.add_column("columns")
    table.add_column("pattern confidence")

    for i, group in enumerate(groups):
        first = group[0]
        pattern = getattr(first, "detected_pattern", None) or {}
        conf = pattern.get("confidence", 0)
        table.add_row(f"{i+1}", str(len(group)), str(len(first.columns)), f"{conf:.0%}" if conf else "—")

    print(table)
    print()


def _configure_defaults(data_path: Path) -> Dict[str, str]:
    print("[bold] default configuration [/bold]")
    defaults = {}
    proposed = data_path.name.replace(" ", "_").lower()
    defaults["dataset"] = Prompt.ask("dataset name", default=proposed)
    defaults["target_index"] = Prompt.ask("elasticsearch index prefix", default=f"data_{defaults['dataset']}")
    print("\nlikely dedup fields (empty=none):")
    print("  email, phone, username, name")
    dedup = Prompt.ask("dedup fields (comma-separated)", default="")
    defaults["dedup_fields"] = [f.strip() for f in dedup.split(",") if f.strip()]
    print(f"\n[green] default values saved [/green]")
    return defaults


def _process_group(group: List[Any], group_num: int, total_groups: int, defaults: Dict[str, str]) -> bool:
    first = group[0]
    print(f"\n[bold cyan]group {group_num}/{total_groups}[/bold cyan] ({len(group)} files)")
    _print_group_preview(first)

    action = Prompt.ask("\naction", choices=["e", "b", "s", "n"], default="e")

    if action == "s":
        print("[yellow] group skipped [/yellow]")
        return False
    if action == "n":
        return True
    if action == "b":
        dataset = Prompt.ask("dataset", default=defaults["dataset"])
        index   = Prompt.ask("target index", default=defaults["target_index"])
        for analysis in group:
            yaml_path = generate_yaml([analysis], first.entry.path.parent)
            _batch_update_yaml(yaml_path, dataset, index, defaults["dedup_fields"])
        print(f"[green] {len(group)} YAML files updated in batch [/green]")
        return True

    for analysis in group:
        yaml_path = generate_yaml([analysis], first.entry.path.parent)
        print(f"\n  {yaml_path.name}")
        if Confirm.ask("edit this YAML?", default=True):
            _edit_yaml_interactive(yaml_path, defaults)
    return True


def _print_group_preview(analysis: Any):
    table = Table(show_header=False, box=None, padding=(0, 1))
    table.add_column("key columns", style="magenta")
    table.add_column("type/semantic", style="green")
    for col in analysis.columns[:8]:
        sem = f"{col.inferred_semantic} ({col.semantic_confidence:.0%})" if col.inferred_semantic else "—"
        table.add_row(col.name, f"{col.inferred_type}/{sem}")
    print(table)


def _batch_update_yaml(yaml_path: Path, dataset: str, index: str, dedup_fields: List[str]):
    try:
        with open(yaml_path, 'r', encoding='utf-8') as f:
            data = yaml.safe_load(f) or {}
        data['dataset'] = dataset
        data['target_index'] = index
        data['dedup_fields'] = dedup_fields
        with open(yaml_path, 'w', encoding='utf-8') as f:
            yaml.dump(data, f, allow_unicode=True, sort_keys=False, default_flow_style=False)
    except Exception as e:
        print(f"[red]error updating {yaml_path}: {e}[/red]")


def _edit_yaml_interactive(yaml_path: Path, defaults: Dict[str, str]):
    try:
        with open(yaml_path, 'r', encoding='utf-8') as f:
            data = yaml.safe_load(f) or {}

        print(f"\n[bold]editing: {yaml_path.name}[/bold]")
        data['dataset']      = Prompt.ask("dataset",      default=data.get('dataset', '') or defaults['dataset'])
        data['target_index'] = Prompt.ask("target_index", default=data.get('target_index', '') or defaults['target_index'])

        current = ' '.join(data.get('dedup_fields', []))
        data['dedup_fields'] = [f.strip() for f in Prompt.ask("dedup_fields (comma-separated)", default=current).split(',') if f.strip()]

        data.setdefault('validation', {})['enabled'] = Confirm.ask("enable validation?", default=False)
        data.setdefault('performance', {})['workers'] = int(Prompt.ask("parallel workers", default="4"))

        with open(yaml_path, 'w', encoding='utf-8') as f:
            yaml.dump(data, f, allow_unicode=True, sort_keys=False, default_flow_style=False)
        print(f"[green] {yaml_path.name} updated [/green]")
    except Exception as e:
        print(f"[red]error editing {yaml_path}: {e}[/red]")


def _print_final_summary(configured: int, skipped: int, total: int):
    print("\n" + "=" * 60)
    print("[bold green] configuration summary [/bold green]")
    print(f"configured: {configured}")
    print(f"skipped:    {skipped}")
    print(f"total:      {total}")
    print("=" * 60)
