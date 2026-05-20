# Migrationspipeline — Codebase Guide

Dies ist die Pipeline aus der Bachelorthesis "Generative KI im Data Engineering: Prototypische Entwicklung einer LLM-basierten Migrationspipeline zur Transformation von Legacy-ETL-Workflows in PySpark-Code".

Diese Datei ist für Code-Agents, die an der **Pipeline-Codebasis** arbeiten. Sie beschreibt nicht die Migration selbst — die Prompts liegen in `src/llm/prompts/system_v*.md` (Rollenzuweisung) und `src/llm/prompts/migration_v*.md` (Anweisungen + Mapping-Placeholder).

## Architektur

Pipes-and-Filters mit vier Filtern (siehe Kapitel 3.1 der Thesis). Jeder Filter ist ein Modul mit einer klar typisierten Schnittstelle (`input -> output`). Filter halten keinen State über Aufrufe hinweg.

```
input/*.xml
   │
   ▼  Filter 1: Metadaten-Parser
src/parser/parser.py            → dict (PowerCenter-Mapping), JSON-Dump im run_dir
   │
   ▼  Filter 2: Prompt + LLM
src/llm/client.py               → str (Roh-LLM-Antwort) + Request/Response-Log
   │
   ▼  Filter 3: Codegen
src/codegen/extractor.py        → output/code/<scenario>.py
   │
   ▼  Filter 4: Evaluation
src/evaluation/runner.py        → subprocess (Spark-Session)
src/evaluation/comparator.py    → dict (Pass/Fail + Aggregate + Diff)
```

Entry Point ist `run.py`. Aufruf: `python run.py --scenario <Name>`. Einzelne Filter sind unabhängig aufrufbar (z.B. `python -m src.parser.parser input/m_DimCurrency.xml`).

## Verzeichnisstruktur

```
migration-pipeline/
├── CLAUDE.md
├── pyproject.toml
├── run.py                          # Entry Point: orchestriert alle Filter
├── config.yaml                     # Pfade, Modell-Config, Prompt-Pfade
├── .env / .env.example             # ANTHROPIC_API_KEY (nicht im Repo)
├── input/                          # PowerCenter-XML (m_DimCurrency.xml, m_SalesOrderAggregate.xml, m_DimProduct.xml)
├── data/
│   ├── source/                     # Parquet-Export aus AdventureWorks2022
│   └── ground_truth/               # Parquet-Export aus PowerCenter-Lauf
├── output/
│   ├── code/                       # generierte .py-Skripte
│   ├── results/                    # Output der generierten Skripte (Delta/Parquet)
│   └── reports/                    # pro Lauf: mapping.json, request.json,
│                                   #   response.json, generated_code.py,
│                                   #   evaluation.json, run.log
├── src/
│   ├── parser/
│   │   ├── parser.py               # XML -> Mapping-Dict (lxml)
│   │   └── models.py               # Builder-Funktionen fuer Mapping-Dict
│   ├── llm/
│   │   ├── client.py               # Anthropic-SDK-Wrapper, Retry mit Backoff
│   │   └── prompts/
│   │       ├── system_v1.md        # Rollenzuweisung (Senior Data Engineer)
│   │       └── migration_v1.md     # <anweisungen> + <mapping>-Placeholder
│   ├── codegen/
│   │   └── extractor.py            # Markdown-Codeblock -> .py persistieren
│   └── evaluation/
│       ├── runner.py               # generiertes Skript via subprocess
│       ├── comparator.py           # 3-stufige Evaluation (Counts, Aggregate, Diff)
│       └── scenarios.yaml          # pro Szenario: Whitelist, Schluessel, Tabellen
```

## Szenarien (Kapitel 3.4)

1. **DimCurrency** — Schluesselgenerierung an Dimensionstabelle (linearer Fluss + Sequence Generator).
2. **SalesOrderAggregate** — Inner Join + Aggregator (SUM/COUNT/MIN/MAX pro ProductID).
3. **DimProduct** — Slowly Changing Dimension Typ 2 (Lookup + Router + Update Strategy).

Definition in `src/evaluation/scenarios.yaml`.

## Konventionen

### Python

- Python 3.14
- Type Hints, wo sie Mehrwert bringen (kein Zwang)
- Mapping-Repraesentation als Python-`dict` (Builder-Funktionen in `src/parser/models.py`) — kein Pydantic, kein dataclass. Die JSON-Serialisierung des Dicts ist **das** Uebergabeformat zum LLM und zugleich Log-Format.
- Keine `print()` — `logging` mit Modul-Loggern (`logger = logging.getLogger(__name__)`)
- Keine globalen Zustaende, keine Singletons
- Funktionen unter 40 Zeilen; wenn laenger, dann zerlegen

### Abhängigkeiten

Erlaubt (siehe `pyproject.toml`):
- `pyspark` (Apache 2.0)
- `delta-spark` (Delta-Lake-Extensions; wird vom Comparator zum Lesen des
  Generierten Outputs benoetigt und vom generierten Code zur Laufzeit per
  `configure_spark_with_delta_pip` aufgeloest)
- `anthropic` (offizielles SDK)
- `lxml` (XML-Parsing — robuster als `xml.etree.ElementTree`)
- `pyyaml` (Config)
- `python-dotenv` (`.env` fuer API-Keys)

Nicht ohne Ruecksprache hinzufuegen — die BT argumentiert mit minimalem Footprint.

### LLM-Calls

- Modell: `claude-opus-4-7` (siehe `config.yaml`, ueberschreibbar)
- `temperature=0` (Reproduzierbarkeit, vgl. Kapitel 3.1)
- `max_tokens=16384`
- Retry-Logik: max. 3 Versuche bei `RateLimitError` oder `APIConnectionError`, exponentielles Backoff
- Request + Response werden vollstaendig in `output/reports/<scenario>_<timestamp>/` protokolliert (Forschungsdaten fuer Kapitel 5)

### PySpark

- SparkSession lokal (`master("local[*]")`)
- Quelldaten ausschliesslich als Parquet aus `data/source/` lesen (kein JDBC)
- Generierter Code schreibt nach `output/results/<scenario>/`
- Schemas explizit deklarieren, kein `inferSchema=True`

### Evaluation (Kapitel 3.3, 3-stufiges Modell)

1. **Laufzeit:** Subprozess-Exit-Code != 0 -> Abbruch (`runner.py`).
2. **Quantitativ:** Zeilenanzahl + SUM/MIN/MAX-Aggregate auf numerische Spalten (`comparator._aggregate_diff`).
3. **Feldweise:** symmetrische Differenz via `DataFrame.subtract()` auf normalisierten DataFrames.

Normalisierung vor dem Vergleich:
1. Spalten-Whitelist aus `scenarios.yaml` filtern (Surrogate-Keys, Load-Timestamps ausgeschlossen)
2. Sortierung nach fachlichem Schluessel
3. Numerische Spalten auf gemeinsame Praezision gerundet (Default: 6 Nachkommastellen)
4. Strings: `trim()`, kein Casefold (Currency-Codes sind case-sensitive)

Alle abweichenden Datensaetze werden mit Marker `extra_in_actual` bzw. `missing_in_actual` in `evaluation.json` aufgenommen (keine Truncation — Forschungsdaten fuer Kapitel 5).

### Logging und Reproduzierbarkeit

Jeder Pipeline-Lauf erzeugt ein Report-Verzeichnis (run_dir) unter `output/reports/<scenario>_<timestamp>/`:
- `mapping.json` — bereinigtes Mapping aus Filter 1
- `request.json` — vollstaendiger LLM-Request
- `response.json` — vollstaendige LLM-Antwort
- `generated_code.py` — Kopie des generierten Codes
- `evaluation.json` — Pass/Fail, Counts, Aggregate, alle Diff-Zeilen
- `run.log` — Logging-Output

Diese Reports sind Forschungsdaten fuer Kapitel 5. Nicht loeschen, nicht ueberschreiben.

## Was diese Pipeline NICHT tut

- Sie generiert keine Tests fuer den generierten PySpark-Code
- Sie modifiziert keine PowerCenter-XML
- Sie greift nicht auf SQL Server zu — Datenexport erfolgt manuell via SSMS
- Sie deployt keinen Code in produktive Umgebungen
- Sie behandelt keine LLM-Fehler ausserhalb von Rate-Limit/Verbindungsfehlern (bewusste Einschraenkung des PoC, Kapitel 4.3)

## Anweisungen für Code-Agents

- Wenn du einen Filter aenderst, pruefe die Schnittstelle zum naechsten Filter (Typen, Felder)
- Wenn du den Migrations-Prompt aenderst, lege eine neue Versionsdatei an (`migration_v2.md`), ueberschreibe nicht v1 — beide Versionen werden in Kapitel 5 verglichen
- Wenn du Abhaengigkeiten hinzufuegen willst, frag vorher
- Bei jedem Pipeline-Lauf: vollstaendige Reports schreiben, niemals nur Teilausgaben
