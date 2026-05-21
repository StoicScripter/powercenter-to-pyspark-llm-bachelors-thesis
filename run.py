"""

Entry Point der Migrationspipeline.
Die Pipeline besteht aus 4 Filtern:
1. Parser: XML-Mapping --> Python-Dict
2. LLM: Mapping + Prompt --> LLM-Antwort
3. Codegen: LLM-Antwort --> persistiertes .py-Skript
4. Evaluation: Skript ausführen + Ergebnis mit Ground Truth vergleichen

Steuerung über die Kommandozeile; Anpassung von Parametern über config.yaml.

Aufruf:
    python run.py --scenario DimCustomer

"""
import argparse
import json
import logging
import sys
from datetime import datetime
from pathlib import Path

import yaml

from src.codegen.extractor import extract_python, save
from src.evaluation.comparator import compare
from src.evaluation.runner import run_generated, seed_output_dir
from src.llm.client import generate, save_request_response
from src.parser.parser import parse

logger = logging.getLogger("pipeline")


def load_yaml(path):
    return yaml.safe_load(Path(path).read_text(encoding="utf-8"))


def setup_logging(report_dir):
    report_dir.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        handlers=[
            logging.StreamHandler(sys.stderr),
            logging.FileHandler(report_dir / "run.log", encoding="utf-8"),
        ],
        force=True,
    )


def run(scenario_name, config_path):
    config = load_yaml(config_path)
    scenarios = load_yaml(config["paths"]["scenarios"])["scenarios"]
    if scenario_name not in scenarios:
        sys.stderr.write(f"Szenario '{scenario_name}' nicht in scenarios.yaml.\n")
        return 2
    scenario_cfg = scenarios[scenario_name]

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    report_dir = Path(config["paths"]["output_reports"]) / f"{scenario_name}_{timestamp}"
    setup_logging(report_dir)
    logger.info("Pipeline-Lauf: scenario=%s timestamp=%s", scenario_name, timestamp)

    # Filter 1: Parser
    mapping = parse(Path(scenario_cfg["xml"]))
    (report_dir / "mapping.json").write_text(
        json.dumps(mapping, indent=2, default=str), encoding="utf-8"
    )

    # Filter 2: LLM
    system_prompt = Path(config["paths"]["prompts"]["system"]).read_text(encoding="utf-8")
    migration_prompt = Path(config["paths"]["prompts"]["migration"]).read_text(encoding="utf-8")
    llm_cfg = config["llm"]
    response = generate(
        mapping,
        system_prompt,
        migration_prompt,
        model=llm_cfg["model"],
        temperature=(float(llm_cfg["temperature"]) if llm_cfg.get("temperature") is not None else None),
        max_tokens=int(llm_cfg["max_tokens"]),
        max_retries=int(llm_cfg["max_retries"]),
        backoff_base_seconds=float(llm_cfg["backoff_base_seconds"]),
    )
    save_request_response(response, report_dir)

    # Filter 3: Codegen
    code = extract_python(response["raw"])
    script_path = save(scenario_name, code, Path(config["paths"]["output_code"]))
    (report_dir / "generated_code.py").write_text(code, encoding="utf-8")

    # Filter 4: Evaluation
    source_dir = Path(config["paths"]["source_data"])
    output_data_dir = Path(config["paths"]["output_results"]) / scenario_name
    if scenario_cfg.get("initial_state"):
        seed_output_dir(Path(scenario_cfg["initial_state"]), output_data_dir)
    actual_path = run_generated(script_path, source_dir, output_data_dir)
    expected_path = Path(config["paths"]["ground_truth"]) / scenario_cfg["target_table"]
    result = compare(actual_path, expected_path, scenario_cfg)

    (report_dir / "evaluation.json").write_text(
        json.dumps(result, indent=2, default=str), encoding="utf-8"
    )
    logger.info("Evaluation: passed=%s actual=%d expected=%d",
                result["passed"], result["row_count_actual"], result["row_count_expected"])
    return 0 if result["passed"] else 1


def main(argv=None):
    arg_parser = argparse.ArgumentParser(description="LLM-Migrationspipeline")
    arg_parser.add_argument("--scenario", required=True, help="Szenarioname aus scenarios.yaml")
    arg_parser.add_argument("--config", default="config.yaml", help="Pfad zu config.yaml")
    args = arg_parser.parse_args(argv)
    return run(args.scenario, args.config)


if __name__ == "__main__":
    raise SystemExit(main())
