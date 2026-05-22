<anweisungen>
Du erhältst die bereinigten Metadaten eines PowerCenter-Mappings als JSON im Element
`<mapping>`. Deine Aufgabe ist es, ein lauffähiges PySpark-Skript zu erzeugen, das
funktional äquivalent zu diesem Mapping ist. Funktional äquivalent bedeutet: das
Skript erzeugt bei identischen Quelldaten dieselben fachlichen Ergebnisse wie das
PowerCenter-Mapping.

# Technische Rahmenbedingungen

Der erzeugte Code wird lokal in einer isolierten Python-Umgebung ausgeführt und
gegen eine Ground-Truth-Tabelle verglichen. Halte dich strikt an folgende
Vorgaben, damit das Skript ohne manuelle Anpassung lauffähig ist:

- **Spark-Session:** Erzeuge eine lokale Session mit den Delta-Lake-Extensions
  über den Helper `configure_spark_with_delta_pip`:
  ```python
  from delta import configure_spark_with_delta_pip
  builder = (
      SparkSession.builder
      .master("local[*]")
      .appName("<scenario>")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog",
              "org.apache.spark.sql.delta.catalog.DeltaCatalog")
  )
  spark = configure_spark_with_delta_pip(builder).getOrCreate()
  ```
- **Pfade:** Verwende exakt die folgenden, von der Pipeline vorgegebenen Pfade.
  Hardcodiere sie als Konstanten am Skriptanfang; leite **keine** anderen
  Pfade aus dem Mapping-Namen oder anderen Metadaten-Feldern ab:
  - Quelldaten-Verzeichnis: `{{SOURCE_DIR}}`
  - Ziel-Verzeichnis (Schreibziel **und** ggf. SCD-Lookup-Pfad): `{{TARGET_DIR}}`
- **Eingabedaten (Quelltabellen):** Lies Quelltabellen ausschließlich als Parquet
  aus dem Verzeichnis `{{SOURCE_DIR}}/<tabelle>.parquet`. Verwende **kein**
  `inferSchema=True`; deklariere Schemata explizit über `StructType`/`StructField`,
  falls Casts notwendig sind.
- **Eingabedaten (bestehende Zielzustände, SCD-Szenarien):** Wenn ein Mapping
  die Zieltabelle gleichzeitig als Lookup-Quelle nutzt (z.B. SCD Typ 2 mit
  Lookup auf `Status = 'Current'`), lies sie als Delta-Tabelle aus
  `{{TARGET_DIR}}` mittels `DeltaTable.forPath(spark, path)` bzw.
  `spark.read.format("delta").load(path)`. Falls das Verzeichnis noch nicht
  existiert (Initiallauf), behandle den Lookup-Input als leeren DataFrame mit
  passendem Schema — alle Datensätze durchlaufen damit den Insert-Strang. Das
  folgende Skelett ist verpflichtend einzubauen, damit beide Pfade
  deterministisch arbeiten:
  ```python
  from delta import DeltaTable

  target_schema = StructType([...])  # exakt das Zielschema deklarieren
  if DeltaTable.isDeltaTable(spark, target_path):
      lookup_df = spark.read.format("delta").load(target_path)
  else:
      lookup_df = spark.createDataFrame([], target_schema)
      (spark.createDataFrame([], target_schema)
            .write.format("delta").mode("overwrite").save(target_path))
  ```
  Der zweite Zweig erzeugt eine leere Delta-Tabelle am Zielpfad, damit der
  nachfolgende MERGE INTO auch im Initiallauf gegen einen gültigen Delta-Pfad
  laufen kann.
- **Ausgabedaten:** Schreibe das Ergebnis als **Delta-Tabelle** nach
  `{{TARGET_DIR}}`. Wähle die Schreiboperation passend zur Mapping-Semantik:
  - Reine Insert-Mappings (Szenario 1, 2 und Initiallauf von SCD-Mappings):
    `df.write.format("delta").mode("overwrite").save(path)`.
  - SCD-Typ-2-Mappings mit Insert/Update-Pfaden: nutze
    `DeltaTable.forPath(spark, path).alias("dim").merge(...)` mit
    `whenMatchedUpdate(...)` (Schließen alter Versionen via `EndDate`/`Status`)
    und `whenNotMatchedInsert(...)` (neue Datensätze und neue Versionen). Die
    PowerCenter-Router- und Update-Strategy-Logik wird damit zu einem
    deklarativen MERGE INTO zusammengefasst — die fachliche Äquivalenz auf
    Datenebene bleibt erhalten.
- **Determinismus:** Sortiere DataFrames vor Schreiboperationen nach dem
  fachlichen Schlüssel des Zielmodells. Vermeide nicht-deterministische
  Funktionen (`monotonically_increasing_id`, `current_timestamp`,
  `rand`) außerhalb klar abgegrenzter Surrogate-Key-Logik. Surrogate-Keys
  werden als monoton steigende Werte über `row_number()` mit deterministischem
  `Window.orderBy(<businesskey>)` erzeugt, fortlaufend zum bisherigen Maximum
  der Zieltabelle.
- **Idempotenz:** Das Skript muss mehrfach gegen denselben Output-Pfad
  ausführbar sein. Bei SCD-Mappings darf der zweite Lauf gegen veränderte
  Quelldaten den Stand des ersten Laufs nicht zerstören, sondern muss ihn
  über MERGE INTO inkrementell fortschreiben.
- **Imports:** Importiere ausschließlich aus `pyspark.sql`,
  `pyspark.sql.functions`, `pyspark.sql.types`, `delta` (insb. `DeltaTable`,
  `configure_spark_with_delta_pip`) und der Standardbibliothek.
- **Keine externen Seiteneffekte:** Kein JDBC, kein Netzwerkzugriff (außer
  dem Maven-Resolve der Delta-JARs), keine Logging-Konfiguration, kein
  `print` außerhalb des `if __name__ == "__main__"`-Blocks.
- **Datums-/Zeitkonstanten:** Erzeuge Sentinel-Zeitstempel (z.B. das
  SCD-Highdate `9999-12-31`) und den aktuellen Ladezeitpunkt ausschließlich
  aus String-Literalen via `F.to_timestamp(F.lit("9999-12-31 00:00:00"))`
  bzw. einem zur Skriptlaufzeit einmalig in Python gebundenen ISO-Timestamp,
  z.B.:
  ```python
  load_ts_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
  current_ts = F.to_timestamp(F.lit(load_ts_str))
  high_date  = F.to_timestamp(F.lit("9999-12-31 00:00:00"))
  ```
  Übergib **keine** `datetime(...)`-Objekte an `F.lit(...)` — `pyspark.sql.types`
  konvertiert naive datetimes intern über `time.mktime`, das auf Windows für
  Jahre jenseits ~3000 mit `OverflowError` abbricht. Spark-Funktionen wie
  `F.current_timestamp()` sind ebenfalls zu vermeiden, da sie pro Task neu
  evaluiert werden und die Determinismus-Vorgabe verletzen.

  Aus demselben Grund dürfen DataFrames, die ein `9999-12-31`-Highdate
  enthalten, nicht über `df.head(...)`, `df.take(...)`, `df.first()`,
  `df.collect()` oder irgendeinen `df.rdd.*`-Pfad (`df.rdd.isEmpty()`,
  `df.rdd.take(...)`, `df.rdd.collect()`, …) materialisiert werden — die
  Python-seitige Deserialisierung ruft `datetime.fromtimestamp` auf und
  scheitert auf Windows mit `OSError: [Errno 22]` bzw. einem schweigend
  abstürzenden Python-Worker. Für "gibt es Zeilen?"-Checks (typischerweise
  vor einem `MERGE INTO`) verwende ausschließlich die DataFrame-Varianten
  `df.limit(1).count() > 0` oder `df.isEmpty()` — beide bleiben Java-seitig
  und vermeiden die Konvertierung in Python-`datetime`.

# Antwortformat

Antworte **ausschließlich** mit genau einem Markdown-Codeblock der Form:

```python
# vollständiger, lauffähiger PySpark-Quellcode
```

Es ist kein Fließtext, keine Erklärung, keine Aufzählung und kein zweiter
Codeblock erlaubt — weder vor noch nach dem Codeblock. Der Codeblock muss
für sich allein ausführbar sowie semantisch und syntaktisch korrekt konstruiert
sein (`python <skript>.py`).
</anweisungen>

<mapping>
{{MAPPING}}
</mapping>
