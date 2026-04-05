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
    """Phase interactive de configuration des YAML après dry-run."""
    
    print(Panel.fit("[bold green]🎯 Configuration interactive des schemas[/bold green]", 
                    padding=(1, 2)))
    print()
    
    # Étape 1 : Résumé des groupes
    _print_groups_summary(result.groups)
    
    # Étape 2 : Configuration des valeurs par défaut
    defaults = _configure_defaults(result.data_path)
    
    # Étape 3 : Traitement groupe par groupe
    configured = 0
    skipped = 0
    
    for group_idx, group in enumerate(result.groups):
        if _process_group(group, group_idx + 1, len(result.groups), defaults):
            configured += 1
        else:
            skipped += 1
    
    # Étape 4 : Résumé final
    _print_final_summary(configured, skipped, len(result.groups))
    
    print(f"\n[bold green]✅ Configuration terminée ![/bold green]")
    print(f"Schemas édités : {data_path / '.schrod'}")
    print("\nProchaines étapes :")
    print("  python3 -m pipeline ingest .")


def _print_groups_summary(groups: List[List[Any]]):
    table = Table(title="Groupes de fichiers similaires", box=None)
    table.add_column("Groupe", style="cyan")
    table.add_column("Fichiers")
    table.add_column("Colonnes")
    table.add_column("Confiance pattern")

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
    """Configure les valeurs par défaut pour tous les YAML."""
    print("[bold]📋 Configuration par défaut[/bold]")
    
    defaults = {}
    
    # Dataset name
    proposed = data_path.name.replace(" ", "_").lower()
    defaults["dataset"] = Prompt.ask("Dataset name", default=proposed)
    
    # Target index prefix
    proposed = f"data_{defaults['dataset']}"
    defaults["target_index"] = Prompt.ask("Index ES prefix", default=proposed)
    
    # Dedup fields
    print("\nChamps de dédup probables (vide=aucun) :")
    print("  email, phone, username, name")
    dedup = Prompt.ask("Champs dédup (séparés par virgule)", default="")
    defaults["dedup_fields"] = [f.strip() for f in dedup.split(",") if f.strip()]
    
    print(f"\n[green]✓ Valeurs par défaut enregistrées[/green]")
    return defaults


def _process_group(group: List[Any], group_num: int, total_groups: int, defaults: Dict[str, str]) -> bool:
    """Traite un groupe de YAML similaires."""
    first = group[0]
    
    print(f"\n[bold cyan]Groupe {group_num}/{total_groups}[/bold cyan] ({len(group)} fichiers)")
    _print_group_preview(first)
    
    action = Prompt.ask(
        "\nAction",
        choices=["e", "b", "s", "n"],
        default="e"
    )
    
    if action == "s":
        print("[yellow]⏭️  Groupe sauté[/yellow]")
        return False
    
    if action == "n":
        return True  # Skip silencieux
    
    if action == "b":
        # Batch : même config pour tout le groupe
        dataset = Prompt.ask("Dataset", default=defaults["dataset"])
        index = Prompt.ask("Target index", default=defaults["target_index"])
        
        for analysis in group:
            yaml_path = generate_yaml([analysis], first.entry.path.parent)
            _batch_update_yaml(yaml_path, dataset, index, defaults["dedup_fields"])
        
        print(f"[green]✓ {len(group)} YAML mis à jour en batch[/green]")
        return True
    
    # Édition individuelle
    for i, analysis in enumerate(group):
        yaml_path = generate_yaml([analysis], first.entry.path.parent)
        print(f"\n  📄 {yaml_path.name}")
        
        if Confirm.ask("Éditer ce YAML ?", default=True):
            _edit_yaml_interactive(yaml_path, defaults)
    
    return True


def _print_group_preview(analysis: Any):
    table = Table(show_header=False, box=None, padding=(0, 1))
    table.add_column("Colonnes clés", style="magenta")
    table.add_column("Type/Sémantique", style="green")
    
    for col in analysis.columns[:8]:
        sem = f"{col.inferred_semantic} ({col.semantic_confidence:.0%})" if col.inferred_semantic else "—"
        table.add_row(col.name, f"{col.inferred_type}/{sem}")
    
    print(table)


def _batch_update_yaml(yaml_path: Path, dataset: str, index: str, dedup_fields: List[str]):
    """Met à jour un YAML avec les valeurs batch."""
    try:
        with open(yaml_path, 'r', encoding='utf-8') as f:
            data = yaml.safe_load(f) or {}
        
        data['dataset'] = dataset
        data['target_index'] = index
        data['dedup_fields'] = dedup_fields
        
        with open(yaml_path, 'w', encoding='utf-8') as f:
            yaml.dump(data, f, allow_unicode=True, sort_keys=False, default_flow_style=False)
    except Exception as e:
        print(f"[red]Erreur mise à jour {yaml_path}: {e}[/red]")


def _edit_yaml_interactive(yaml_path: Path, defaults: Dict[str, str]):
    """Éditeur interactif pour un YAML."""
    try:
        with open(yaml_path, 'r', encoding='utf-8') as f:
            data = yaml.safe_load(f) or {}
        
        print(f"\n[bold]Édition : {yaml_path.name}[/bold]")
        
        # Dataset
        current = data.get('dataset', '')
        new = Prompt.ask("dataset", default=current or defaults['dataset'])
        data['dataset'] = new
        
        # Target index
        current = data.get('target_index', '')
        new = Prompt.ask("target_index", default=current or defaults['target_index'])
        data['target_index'] = new
        
        # Dedup fields
        current = ' '.join(data.get('dedup_fields', []))
        new = Prompt.ask("dedup_fields (séparés par virgule)", default=current)
        data['dedup_fields'] = [f.strip() for f in new.split(',') if f.strip()]
        
        # Validation
        data.setdefault('validation', {})['enabled'] = Confirm.ask("Activer validation ?", default=False)
        
        # Performance
        data.setdefault('performance', {})['workers'] = int(Prompt.ask("Workers parallèles", default="4"))
        
        with open(yaml_path, 'w', encoding='utf-8') as f:
            yaml.dump(data, f, allow_unicode=True, sort_keys=False, default_flow_style=False)
        
        print(f"[green]✓ {yaml_path.name} mis à jour[/green]")
        
    except Exception as e:
        print(f"[red]Erreur édition {yaml_path}: {e}[/red]")


def _print_final_summary(configured: int, skipped: int, total: int):
    print("\n" + "="*60)
    print("[bold green]📊 RÉSUMÉ CONFIGURATION[/bold green]")
    print(f"✓ Configurés : {configured}")
    print(f"⏭️  Sautés     : {skipped}")
    print(f"📁 Total      : {total}")
    print("="*60)
