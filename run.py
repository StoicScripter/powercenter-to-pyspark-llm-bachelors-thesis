"""Entry Point: orchestriert die vier Filter der Migrationspipeline.

Aufruf:
    python run.py --scenario DimCustomer
    python run.py --scenario DimCustomer --skip-evaluation

Hinweis Windows: PySpark benoetigt winutils.exe und HADOOP_HOME.
"""
from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

import yaml

from src.codegen.extractor import extract_python, persist
from src.evaluation.comparator import compare
from src.evaluation.runner import run_generated
from src.llm.client import AnthropicClient, generate, persist_request_response
from src.parser.parser import parse

logger = logging.getLogger("pipeline")


def _load_yaml(path: Path) -> dict[str, Any]:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def _setup_logging(report_dir: Path) -> None:
    report_dir.mkdir(parents=True, exist_ok=True)
    handlers: list[logging.Handler] = [
        logging.StreamHandler(sys.stderr),
        logging.FileHandler(report_dir / "run.log", encoding="utf-8"),
    ]
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        handlers=handlers,
        force=True,
    )


def run(scenario_name: str, config_path: Path, skip_evaluation: bool) -> int:
    config = _load_yaml(config_path)
    scenarios = _load_yaml(Path(config["paths"]["scenarios"]))["scenarios"]
    if scenario_name not in scenarios:
        sys.stderr.write(f"Szenario '{scenario_name}' nicht in scenarios.yaml.\n")
        return 2
    scenario_cfg = scenarios[scenario_name]

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    report_dir = Path(config["paths"]["output_reports"]) / f"{scenario_name}_{timestamp}"
    _setup_logging(report_dir)
    logger.info("Pipeline-Lauf: scenario=%s timestamp=%s", scenario_name, timestamp)

    # Filter 1: Parser
    xml_path = Path(scenario_cfg["xml"])
    mapping = parse(xml_path)

    # Filter 2: LLM
    system_prompt = Path(config["paths"]["prompts"]["system"]).read_text(encoding="utf-8")
    migration_prompt = Path(config["paths"]["prompts"]["migration"]).read_text(encoding="utf-8")
    llm_cfg = config["llm"]
    client = AnthropicClient(
        model=llm_cfg["model"],
        temperature=float(llm_cfg["temperature"]),
        max_tokens=int(llm_cfg["max_tokens"]),
        max_retries=int(llm_cfg["max_retries"]),
        backoff_base_seconds=float(llm_cfg["backoff_base_seconds"]),
    )
    response = generate(mapping, system_prompt, migration_prompt, client)
    persist_request_response(response, report_dir)

    # Filter 3: Codegen
    code = extract_python(response.raw)
    out_dir = Path(config["paths"]["output_code"])
    script_path = persist(scenario_name, code, out_dir)
    (report_dir / "generated_code.py").write_text(code, encoding="utf-8")

    if skip_evaluation:
        logger.info("Evaluation uebersprungen (--skip-evaluation).")
        return 0

    # Filter 4: Evaluation
    source_dir = Path(config["paths"]["source_data"])
    output_data_dir = Path(config["paths"]["output_results"]) / scenario_name
    actual_path = run_generated(script_path, source_dir, output_data_dir)
    expected_path = Path(config["paths"]["ground_truth"]) / scenario_cfg["target_table"]
    result = compare(actual_path, expected_path, scenario_cfg)

    eval_path = report_dir / "evaluation.json"
    eval_path.write_text(json.dumps(result.to_dict(), indent=2, default=str), encoding="utf-8")
    logger.info("Evaluation: passed=%s actual=%d expected=%d",
                result.passed, result.row_count_actual, result.row_count_expected)
    return 0 if result.passed else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="LLM-Migrationspipeline")
    parser.add_argument("--scenario", required=True, help="Szenarioname aus scenarios.yaml")
    parser.add_argument("--config", default="config.yaml", help="Pfad zu config.yaml")
    parser.add_argument("--skip-evaluation", action="store_true",
                        help="Nur Codegen, keine Spark-Ausfuehrung + Vergleich")
    args = parser.parse_args(argv)
    return run(args.scenario, Path(args.config), args.skip_evaluation)


if __name__ == "__main__":
    raise SystemExit(main())
