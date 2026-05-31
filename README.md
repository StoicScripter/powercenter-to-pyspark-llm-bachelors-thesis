# LLM-Migrationspipeline: PowerCenter → PySpark

Begleit-Code zu meiner Bachelorarbeit. Die Pipeline übersetzt Informatica-PowerCenter-Mappings (XML)
mithilfe eines LLM nach lauffähigem PySpark-Code und prüft das Ergebnis automatisch gegen eine Ground Truth, die aus dem Durchlauf der PowerCenter-Mappings auf Datengrundlage von AdventureWorks2022 gebildet wird.

## Aufbau

Vier hintereinander geschaltete Filter (siehe [run.py](run.py)):

1. **Parser** – liest die PowerCenter-XML und reduziert sie auf ein kompaktes Mapping-Dict.
2. **LLM** – schickt Mapping + Prompts an Claude und erhält ein PySpark-Skript zurück.
3. **Codegen** – extrahiert den Code aus der Antwort und speichert ihn als `.py`.
4. **Evaluation** – führt das Skript aus und vergleicht die erzeugte Tabelle spaltenweise mit der Ground Truth.

Jeder Lauf landet samt Mapping, Prompt/Antwort, generiertem Code und Evaluation unter `output/reports/<scenario>_<timestamp>/`.

## Szenarien

Drei Szenarien mit aufsteigender Komplexität (definiert in [scenarios.yaml](src/evaluation/scenarios.yaml)):

- **DimCurrency** – Schlüsselgenerierung an einer einfachen Dimensionstabelle.
- **SalesOrderAggregate** – Inner Join + Aggregation über mehrere Quelltabellen.
- **DimProduct** – Slowly Changing Dimension Typ 2 mit Lookup, Router und Update-Strategy.

## Setup

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt

cp .env.example .env   # ANTHROPIC_API_KEY eintragen
```

Für die Evaluation müssen die Quelltabellen unter `data/source/` und die erwarteten Ergebnisse
unter `data/ground_truth/` als Parquet vorliegen.

## Ausführen

```bash
python run.py --scenario DimCurrency
```

Exit-Code `0` = bestanden, `1` = Abweichung zur Ground Truth, `2` = Szenario unbekannt.

Modell, Token-Limit und Pfade lassen sich in [config.yaml](config.yaml) anpassen.

---

# LLM Migration Pipeline: PowerCenter → PySpark

Companion code to my bachelor's thesis. The pipeline translates Informatica PowerCenter mappings (XML)
into runnable PySpark code using an LLM and automatically checks the result against a ground truth that
is produced by running the PowerCenter mappings on data from AdventureWorks2022.

## Structure

Four filters chained one after another (see [run.py](run.py)):

1. **Parser** – reads the PowerCenter XML and reduces it to a compact mapping dict.
2. **LLM** – sends mapping + prompts to Claude and receives a PySpark script in return.
3. **Codegen** – extracts the code from the response and saves it as a `.py` file.
4. **Evaluation** – runs the script and compares the resulting table column by column against the ground truth.

Each run is stored — including mapping, prompt/response, generated code and evaluation — under `output/reports/<scenario>_<timestamp>/`.

## Scenarios

Three scenarios of increasing complexity (defined in [scenarios.yaml](src/evaluation/scenarios.yaml)):

- **DimCurrency** – key generation on a simple dimension table.
- **SalesOrderAggregate** – inner join + aggregation across multiple source tables.
- **DimProduct** – Slowly Changing Dimension Type 2 with lookup, router and update strategy.

## Setup

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt

cp .env.example .env   # set ANTHROPIC_API_KEY
```

For the evaluation, the source tables must be present under `data/source/` and the expected results
under `data/ground_truth/` as Parquet.

## Running

```bash
python run.py --scenario DimCurrency
```

Exit code `0` = passed, `1` = deviation from the ground truth, `2` = unknown scenario.

Model, token limit and paths can be adjusted in [config.yaml](config.yaml).

