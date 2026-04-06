from __future__ import annotations

import os
from pathlib import Path
from typing import List, Dict, Any
import yaml
from rich.console import Console
from rich.prompt import Prompt, Confirm
from rich.table import Table
from rich.panel import Panel
from rich import print

from pipeline.dryrun import DryRunResult, generate_yaml
from pipeline.discovery import discover


console = Console()


def interactive_configure(result: DryRunResult, data_path: Path):
    """interactive configuration phase for YAML files after dry-run."""
    
    print(Panel.fit("[bold green] interactive configuration [/bold green]", 
                    padding=(1, 2)))
    print()
    
    # step 1: summary of groups
    _print_groups_summary(result.groups)
    
    # step 2: default values configuration
    defaults = _configure_defaults(result.data_path)
    
    # step 3: group by group processing
    configured = 0
    skipped = 0
    
    for group_idx, group in enumerate(result.groups):
        if _process_group(group, group_idx + 1, len(result.groups), defaults):
            configured += 1
        else:
            skipped += 1
    
    # step 4: final summary
    _print_final_summary(configured, skipped, len(result.groups))
    
    print(f"\n[bold green] configuration finished! [/bold green]")
    print(f"edited schemas: {data_path / '.schrod'}")
    print("\nnext steps:")
    print("  python3 -m pipeline ingest .")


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

        table.add_row(
            f"{i+1}",
            str(len(group)),
            str(len(first.columns)),
            f"{conf:.0%}" if conf else "—"
        )

    print(table)
    print()



def _configure_defaults(data_path: Path) -> Dict[str, str]:
    """configure default values for all YAML files."""
    print("[bold] default configuration [/bold]")
    
    defaults = {}
    
    # dataset name
    proposed = data_path.name.replace(" ", "_").lower()
    defaults["dataset"] = Prompt.ask("dataset name", default=proposed)
    
    # target index prefix
    proposed = f"data_{defaults['dataset']}"
    defaults["target_index"] = Prompt.ask("elasticsearch index prefix", default=proposed)
    
    # dedup fields
    print("\nlikely dedup fields (empty=none):")
    print("  email, phone, username, name")
    dedup = Prompt.ask("dedup fields (comma-separated)", default="")
    defaults["dedup_fields"] = [f.strip() for f in dedup.split(",") if f.strip()]
    
    print(f"\n[green] default values saved [/green]")
    return defaults


def _process_group(group: List[Any], group_num: int, total_groups: int, defaults: Dict[str, str]) -> bool:
    """processes a group of similar YAML files."""
    first = group[0]
    
    print(f"\n[bold cyan]group {group_num}/{total_groups}[/bold cyan] ({len(group)} files)")
    _print_group_preview(first)
    
    action = Prompt.ask(
        "\naction",
        choices=["e", "b", "s", "n"],
        default="e"
    )
    
    if action == "s":
        print("[yellow] group skipped [/yellow]")
        return False
    
    if action == "n":
        return True  # silent skip
    
    if action == "b":
        # batch: same config for entire group
        dataset = Prompt.ask("dataset", default=defaults["dataset"])
        index = Prompt.ask("target index", default=defaults["target_index"])
        
        for analysis in group:
            yaml_path = generate_yaml([analysis], first.entry.path.parent)
            _batch_update_yaml(yaml_path, dataset, index, defaults["dedup_fields"])
        
        print(f"[green] {len(group)} YAML files updated in batch [/green]")
        return True
    
    # individual editing
    for i, analysis in enumerate(group):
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
    """updates a YAML file with batch values."""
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
    """interactive editor for a YAML file."""
    try:
        with open(yaml_path, 'r', encoding='utf-8') as f:
            data = yaml.safe_load(f) or {}
        
        print(f"\n[bold]editing: {yaml_path.name}[/bold]")
        
        # dataset
        current = data.get('dataset', '')
        new = Prompt.ask("dataset", default=current or defaults['dataset'])
        data['dataset'] = new
        
        # target index
        current = data.get('target_index', '')
        new = Prompt.ask("target_index", default=current or defaults['target_index'])
        data['target_index'] = new
        
        # dedup fields
        current = ' '.join(data.get('dedup_fields', []))
        new = Prompt.ask("dedup_fields (comma-separated)", default=current)
        data['dedup_fields'] = [f.strip() for f in new.split(',') if f.strip()]
        
        # validation
        data.setdefault('validation', {})['enabled'] = Confirm.ask("enable validation?", default=False)
        
        # performance
        data.setdefault('performance', {})['workers'] = int(Prompt.ask("parallel workers", default="4"))
        
        with open(yaml_path, 'w', encoding='utf-8') as f:
            yaml.dump(data, f, allow_unicode=True, sort_keys=False, default_flow_style=False)
        
        print(f"[green] {yaml_path.name} updated [/green]")
        
    except Exception as e:
        print(f"[red]error editing {yaml_path}: {e}[/red]")


def _print_final_summary(configured: int, skipped: int, total: int):
    print("\n" + "="*60)
    print("[bold green] configuration summary [/bold green]")
    print(f"configured: {configured}")
    print(f"skipped:    {skipped}")
    print(f"total:      {total}")
    print("="*60)
