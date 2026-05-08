<!--
TODO: Diese Datei enthaelt aktuell den Codebase-Guide (1:1-Kopie der CLAUDE.md)
und ist KEIN LLM-Migrationsprompt. Vor dem ersten Lauf ueberarbeiten.

Erwarteter Inhalt eines Migrationsprompts:
  - Rolle / Aufgabenbeschreibung
  - Input-Schema: das PowerCenterMapping wird als JSON unter dem Platzhalter
    {{MAPPING}} eingesetzt (siehe src/llm/client.py::generate)
  - Output-Constraints:
      * genau ein ```python ...``` Codeblock
      * SparkSession local[*]
      * Quelldaten lesen aus os.environ["SOURCE_DIR"]/<TabellenName> (Parquet)
      * Zieldaten schreiben nach os.environ["OUTPUT_DIR"] (Parquet, mode=overwrite)
      * Schemas explizit deklarieren (kein inferSchema)
  - optional: Few-Shot-Beispiel
-->

# Migrationspipeline — Codebase Guide

Dies ist die Pipeline aus der Bachelorthesis "Generative KI im Data Engineering: Prototypische Entwicklung einer LLM-basierten Migrationspipeline zur Transformation von Legacy-ETL-Workflows in PySpark-Code".

Diese Datei ist für Code-Agents, die an der **Pipeline-Codebasis** arbeiten. Sie beschreibt nicht die Migration selbst — der Migrations-Prompt liegt in `src/llm/prompts/migration_v*.md`.

## Architektur

Pipes-and-Filters mit vier Filtern. Jeder Filter ist ein Modul mit einer klar typisierten Schnittstelle (`input -> output`). Filter dürfen keinen State über Aufrufe hinweg halten.

```
input/*.xml
   │
   ▼  Filter 1: Parser
src/parser/parser.py            → PowerCenterMapping (dataclass)
   │
   ▼  Filter 2: Prompt + LLM
src/llm/client.py               → str (Roh-LLM-Antwort)
   │
   ▼  Filter 3: Codegen
src/codegen/extractor.py        → output/<scenario>.py
   │
   ▼  Filter 4: Evaluation
src/evaluation/runner.py        → EvaluationResult (Pass/Fail + Diff)
```

Entry Point ist `run.py`. Einzelne Filter sind unabhängig aufrufbar (für Tests und Debugging).

## Verzeichnisstruktur

```
migration-pipeline/
├── CLAUDE.md
├── pyproject.toml
├── run.py                          # Entry Point: orchestriert alle Filter
├── config.yaml                     # API-Keys via .env, Pfade, Szenario-Definitionen
├── input/                          # PowerCenter-XML (manuell befüllt)
├── data/
│   ├── source/                     # Parquet-Export aus AdventureWorks2022
│   └── ground_truth/               # Parquet-Export aus PowerCenter-Lauf
├── output/
│   ├── code/                       # generierte .py-Dateien
│   ├── results/                    # Output der generierten Skripte (Parquet)
│   └── reports/                    # Evaluationsberichte (JSON + Markdown)
├── src/
│   ├── parser/
│   │   ├── parser.py               # XML -> PowerCenterMapping
│   │   └── models.py               # dataclasses: Source, Target, Transformation, …
│   ├── llm/
│   │   ├── client.py               # Anthropic API Wrapper
│   │   └── prompts/
│   │       ├── system_v1.md
│   │       └── migration_v1.md
│   ├── codegen/
│   │   └── extractor.py            # Markdown-Fence-Parsing, .py persistieren
│   └── evaluation/
│       ├── runner.py               # ruft generiertes Skript auf
│       ├── comparator.py           # strikter Feldvergleich auf Spalten-Whitelist
│       └── scenarios.yaml          # pro Szenario: Whitelist, Schlüssel, Quell-/Zieltabellen
└── tests/
    ├── test_parser.py
    ├── test_codegen.py
    └── test_comparator.py
```

## Konventionen

### Python

- Python 3.14
- Type Hints überall (`from __future__ import annotations`)
- `dataclasses` für Datenmodelle (kein Pydantic — minimieren externer Abhängigkeiten)
- Keine `print()` — `logging` mit Modul-Loggern (`logger = logging.getLogger(__name__)`)
- Keine globalen Zustände, keine Singletons
- Funktionen unter 40 Zeilen; wenn länger, dann zerlegen

### Abhängigkeiten

Erlaubt:
- `pyspark` (Apache 2.0)
- `anthropic` (offizielles SDK)
- `lxml` (XML-Parsing — robuster als `xml.etree.ElementTree` für PowerCenter-XMLs)
- `pyyaml` (Config)
- `python-dotenv` (`.env` für API-Keys)
- `pytest`, `pytest-cov` (Tests)

Nicht ohne Rücksprache hinzufügen — die BT argumentiert mit minimalem Footprint.

### LLM-Calls

- Modell: `claude-sonnet-4-5` (über Config überschreibbar)
- `temperature=0`
- `max_tokens=8192`
- Retry-Logik: max. 3 Versuche bei `RateLimitError` oder `APIConnectionError`, exponentielles Backoff
- Request + Response werden vollständig in `output/reports/<scenario>_run_<timestamp>.json` protokolliert (für 5.x reproduzierbar)

### PySpark

- SparkSession lokal (`master("local[*]")`)
- Quelldaten ausschließlich als Parquet aus `data/source/` lesen (kein JDBC)
- Generierter Code schreibt nach `data/output/<scenario>/`
- Schemas explizit deklarieren, kein `inferSchema=True`

### Evaluation

Strikte funktionale Äquivalenz auf fachlicher Ebene:
- Vor dem Vergleich werden für beide DataFrames (PySpark-Output, Ground Truth) folgende Schritte angewendet:
  1. Spalten-Whitelist aus `scenarios.yaml` filtern (Surrogate-Keys, Load-Timestamps, Prozessmetadaten ausgeschlossen)
  2. Sortierung nach fachlichem Schlüssel (in `scenarios.yaml` definiert)
  3. Numerische Spalten auf gemeinsame Präzision gerundet (Default: 6 Nachkommastellen)
  4. Strings: `trim()`, kein Casefold (Currency-Codes etc. sind case-sensitive)
- Vergleich: Zeilenanzahl + feldweise Gleichheit
- Bei Abweichung: erste 20 abweichende Zeilen werden in den Report geschrieben

### Tests

- `pytest` läuft mit `pytest --cov=src --cov-report=term-missing`
- Jeder Filter hat Unit-Tests mit Fixtures aus `tests/fixtures/`
- Es gibt **keine** Integrationstests, die echte LLM-Calls machen — der `client` wird in Tests gemockt
- Ein End-to-End-Test pro Szenario läuft separat via `pytest tests/e2e/ --runslow`

### Logging und Reproduzierbarkeit

Jeder Pipeline-Lauf erzeugt einen Report unter `output/reports/<scenario>_<timestamp>/`:
- `request.json` — vollständiger LLM-Request
- `response.json` — vollständige LLM-Antwort
- `generated_code.py` — Kopie des generierten Codes
- `evaluation.json` — Pass/Fail, Diff-Statistiken
- `run.log` — Logging-Output

Diese Reports sind Forschungsdaten für Kapitel 5. Nicht löschen, nicht überschreiben.

## Was diese Pipeline NICHT tut

- Sie generiert keine Tests für den generierten PySpark-Code
- Sie modifiziert keine PowerCenter-XML
- Sie greift nicht auf SQL Server zu — Datenexport erfolgt manuell via SSMS
- Sie deployt keinen Code in produktive Umgebungen

## Anweisungen für Code-Agents

- Wenn du eine neue Funktion hinzufügst, schreibe vorher den Test
- Wenn du einen Filter änderst, prüfe die Schnittstelle zum nächsten Filter (Typen, Felder)
- Wenn du den Migrations-Prompt änderst, lege eine neue Versionsdatei an (`migration_v2.md`), überschreibe nicht v1 — beide Versionen werden in Kapitel 5 verglichen
- Wenn du Abhängigkeiten hinzufügen willst, frag vorher
- Bei jedem Pipeline-Lauf: vollständige Reports schreiben, niemals nur Teilausgaben