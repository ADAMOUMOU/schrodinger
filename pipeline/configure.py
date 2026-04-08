from __future__ import annotations

from pathlib import Path
from typing import List, Dict, Any
import yaml
from rich.console import Console
from rich.prompt import Prompt, Confirm
from rich.table import Table
from rich.panel import Panel
from rich import print

from pipeline.dryrun import DryRunResult, generate_yaml, SAMPLE_ROWS


console = Console()


def interactive_configure(
    result: DryRunResult,
    data_path: Path,
    cross_match: bool = False,
):
    if cross_match:
        _interactive_cross_match(result, data_path)
        return

    _interactive_standard(result, data_path)


def _interactive_standard(result: DryRunResult, data_path: Path):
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

    _print_final_summary(configured, skipped, len(result.groups))
    print(f"\n[bold green] configuration finished! [/bold green]")
    print(f"edited schemas: {data_path / '.schrod'}")
    print("\nnext steps:")
    print("  python3 -m pipeline ingest .")


def _interactive_cross_match(result: DryRunResult, data_path: Path):
    from pipeline.semantic_matcher import (
        cross_match_analyses, group_matches,
        AUTO_THRESHOLD, AMBIG_THRESHOLD,
    )

    print(Panel.fit(
        "[bold cyan] starting interactiv review [/bold cyan]",
        padding=(1, 2),
    ))
    print()

    all_analyses = [a for group in result.groups for a in group]
    if len(all_analyses) < 2:
        console.print("[yellow]need at least 2 files for cross-matching[/yellow]")
        return

    console.print(f"analyzing {len(all_analyses)} file(s)…\n")
    matches = cross_match_analyses(all_analyses)

    if not matches:
        console.print("[dim]no semantic links found between files[/dim]\n")
        return

    groups = group_matches(matches, all_analyses)
    console.print(f"[bold]{len(groups)} column group(s) detected[/bold]\n")

    canonical: dict[tuple[str, str], str] = {}

    for idx, group in enumerate(groups, 1):
        _print_column_group(group, idx, len(groups))

        if group.kind == "auto":
            console.print(f"  suggested name: [bold green]{group.suggested_name}[/bold green]")
            answer = Prompt.ask(
                "  target name",
                default=group.suggested_name,
            ).strip()
        else:
            console.print(f"  suggested name: [bold yellow]{group.suggested_name}[/bold yellow]")
            answer = Prompt.ask(
                "  target name (or 'skip')",
                default=group.suggested_name,
            ).strip()

        if answer.lower() == "skip":
            console.print("  [dim]→ skipped[/dim]\n")
            continue

        for member in group.members:
            canonical[(member.file_label, member.col_name)] = answer
        console.print(f"  [green]→ target: {answer}[/green]\n")

    if not canonical:
        console.print("[dim]nothing to update[/dim]")
        return

    _apply_canonical_targets(canonical, all_analyses, data_path)
    _print_cross_match_summary(canonical, groups)


def _print_column_group(group, idx: int, total: int):
    kind_label = "[green]AUTO[/green]" if group.kind == "auto" else "[yellow]AMBIGUOUS[/yellow]"
    console.print(f"[bold]group {idx}/{total}[/bold]  {kind_label}  score ≥ {group.min_score:.0%}")

    tbl = Table(box=None, show_header=True, header_style="bold dim", padding=(0, 2))
    tbl.add_column("file")
    tbl.add_column("column")
    tbl.add_column("semantic")
    tbl.add_column("examples", style="dim")

    for member in group.members:
        sem = f"[green]{member.semantic}[/green]" if member.semantic else "—"
        examples = "  ".join(f'"{v}"' for v in member.sample[:4])
        tbl.add_row(
            f"[cyan]{_short(member.file_label)}[/cyan]",
            f"[yellow]{member.col_name}[/yellow]",
            sem,
            examples,
        )

    console.print(tbl)


def _apply_canonical_targets(canonical: dict, analyses: list, data_path: Path):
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
                console.print(f"[green]✓[/green] updated [cyan]{yaml_path.name}[/cyan]")
        except Exception as e:
            console.print(f"[red]error updating {yaml_path.name}: {e}[/red]")

    console.print()


def _print_cross_match_summary(canonical: dict, groups):
    named = len(set(canonical.values()))
    total_cols = len(canonical)
    print(f"\n[bold green] cross-matching finished [/bold green]")
    print(f"  {named} canonical field(s) assigned to {total_cols} column(s)")
    print(f"  YAML targets updated")


def _short(path_str: str, max_len: int = 30) -> str:
    return path_str if len(path_str) <= max_len else "…" + path_str[-(max_len - 1):]


# ─── standard interactive config (unchanged) ───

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
    console.print(f"\n[bold cyan]=== Group {group_num}/{total_groups} ===[/bold cyan] ({len(group)} files structurally identical)")
    
    if not first.columns:
        console.print("[yellow]0 columns detected in this group. Auto-skipping empty/unparseable files.[/yellow]")
        return True

    _print_visual_parsing_preview(group)
    
    console.print("[bold]Action for this group:[/bold]")
    console.print("  [green]\\[a] accept & map targets[/green] (type comma-separated targets like 'firstname, lastname, status')")
    console.print("  [yellow]\\[b] batch default[/yellow]    (accept as-is and save immediately)")
    console.print("  [blue]\\[e] edit per file[/blue]    (go through each YAML manually)")
    console.print("  [red]\\[p] bad parsing[/red]      (the delimiter or parser is wrong, let me fix it)")
    console.print("  [dim]\\[s] skip[/dim]             (ignore this group for now)")

    action = Prompt.ask("\naction", choices=["a", "b", "e", "p", "s"], default="a")

    if action == "s":
        console.print("[yellow] group skipped [/yellow]")
        return False
        
    if action == "p":
        new_delim = Prompt.ask("Enter the correct delimiter (e.g. ',', ';', '|', '\\t', or type 'skip')").strip()
        if new_delim.lower() == 'skip':
            return False
            
        dataset = Prompt.ask("dataset", default=defaults["dataset"])
        index   = Prompt.ask("target index", default=defaults["target_index"])
        
        for analysis in group:
            yaml_path = generate_yaml([analysis], first.entry.path.parent)
            _force_yaml_parser(yaml_path, new_delim, dataset, index, defaults["dedup_fields"])
        console.print(f"[green] {len(group)} YAML files updated with custom delimiter '{new_delim}'! Please re-run the dryrun to see changes.[/green]")
        return False
        
    if action == "a":
        cols_count = len(first.columns)
        console.print(f"\n[dim]Note: There are {cols_count} columns to map.[/dim]")
        
        suggestions = []
        for col in first.columns:
            suggestions.append(col.inferred_semantic if col.inferred_semantic else col.name)
            
        console.print(f"Suggestion: [dim]{', '.join(suggestions)}[/dim]")
        user_input = Prompt.ask("Targets (comma-separated, leave blank to skip a column)")
        
        targets = [t.strip() for t in user_input.split(",")]
        while len(targets) < cols_count:
            targets.append("")
            
        dataset = Prompt.ask("dataset", default=defaults["dataset"])
        index   = Prompt.ask("target index", default=defaults["target_index"])
        
        for analysis in group:
            yaml_path = generate_yaml([analysis], first.entry.path.parent)
            _batch_update_yaml_with_targets(yaml_path, dataset, index, defaults["dedup_fields"], first.columns, targets)
        
        console.print(f"[green] {len(group)} YAML files mapped automatically! [/green]")
        return True

    if action == "b":
        dataset = Prompt.ask("dataset", default=defaults["dataset"])
        index   = Prompt.ask("target index", default=defaults["target_index"])
        for analysis in group:
            yaml_path = generate_yaml([analysis], first.entry.path.parent)
            _batch_update_yaml(yaml_path, dataset, index, defaults["dedup_fields"])
        console.print(f"[green] {len(group)} YAML files updated in batch [/green]")
        return True

    for analysis in group:
        yaml_path = generate_yaml([analysis], first.entry.path.parent)
        console.print(f"\n  {yaml_path.name}")
        if Confirm.ask("edit this YAML?", default=True):
            _edit_yaml_interactive(yaml_path, defaults)
    return True


def _print_visual_parsing_preview(group: List[Any]):
    import colorsys
    samples = []
    
    for analysis in group[:3]:
        if not analysis.columns:
            continue
            
        max_rows = min([len(col.sample_values) for col in analysis.columns]) if analysis.columns else 0
        if max_rows == 0:
            continue
            
        physical_rows = []
        for r_idx in range(max_rows):
            physical_rows.append([str(col.sample_values[r_idx]) for col in analysis.columns])
            
        if any(physical_rows[0]):
            samples.append((analysis.entry.path.name, physical_rows[0]))
            
        if len(physical_rows) > 1:
            best_row = None
            best_score = -1
            
            for row in physical_rows[1:15]:
                score = sum(1 for v in row if v.strip() and v.lower() not in ("none", "null", "n/a", "-"))
                if score > best_score:
                    best_score = score
                    best_row = row
                    
            if best_row and any(best_row):
                samples.append((analysis.entry.path.name, best_row))

    if not group[0].columns:
        return

    cols_count = len(group[0].columns)
    colors = []
    if cols_count <= 1:
        colors = ["#4da6ff"]
    else:
        for i in range(cols_count):
            hue = i / cols_count
            r, g, b = colorsys.hsv_to_rgb(hue, 0.50, 0.95)
            colors.append(f"#{int(r*255):02x}{int(g*255):02x}{int(b*255):02x}")
        
    header_parts = []
    for i, col in enumerate(group[0].columns):
        c = colors[i]
        header_parts.append(f"[{c}][bold]{col.name}[/bold][/{c}]")
    console.print("  [dim]columns:[/dim] " + " | ".join(header_parts))
    console.print()
    
    for file_name, row in samples:
        row_parts = []
        for i, val in enumerate(row):
            c = colors[i]
            safe_val = str(val).replace("\n", " ")[:40]
            # Escape rich brackets
            safe_val = safe_val.replace("[", "\\[")
            row_parts.append(f"[{c}]{safe_val}[/{c}]")
        console.print(f"  [dim]{_short(file_name, 15)}[/dim]  " + " | ".join(row_parts))
    console.print()


def _force_yaml_parser(yaml_path: Path, delimiter: str, dataset: str, index: str, dedup_fields: List[str]):
    import yaml
    try:
        with open(yaml_path, 'r', encoding='utf-8') as f:
            data = yaml.safe_load(f) or {}
            
        data['dataset'] = dataset
        data['target_index'] = index
        data['dedup_fields'] = dedup_fields
        
        if delimiter == "\\t":
            delimiter = "\t"
            
        data["raw_parser"] = {
            "mode": "csv" if delimiter in [",", ";", "\t", "|"] else "delimiter",
            "delimiter": delimiter,
            "source_field": "line"
        }
        with open(yaml_path, 'w', encoding='utf-8') as f:
            yaml.dump(data, f, allow_unicode=True, sort_keys=False, default_flow_style=False)
    except Exception as e:
        console.print(f"[red]error updating {yaml_path}: {e}[/red]")


def _batch_update_yaml_with_targets(yaml_path: Path, dataset: str, index: str, dedup_fields: List[str], columns: List[Any], targets: List[str]):
    import yaml
    try:
        with open(yaml_path, 'r', encoding='utf-8') as f:
            data = yaml.safe_load(f) or {}
            
        data['dataset'] = dataset
        data['target_index'] = index
        data['dedup_fields'] = dedup_fields
        
        mapping = data.get("field_mapping", {})
        for col, target in zip(columns, targets):
            if col.name not in mapping:
                mapping[col.name] = {"target": col.name}
            if target:
                mapping[col.name]["target"] = target
                
        data["field_mapping"] = mapping
        
        with open(yaml_path, 'w', encoding='utf-8') as f:
            yaml.dump(data, f, allow_unicode=True, sort_keys=False, default_flow_style=False)
    except Exception as e:
        console.print(f"[red]error updating {yaml_path}: {e}[/red]")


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
