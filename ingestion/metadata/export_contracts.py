# To govern and document the Source Contracts
# this script converts your Pydantic models into standard JSON Schema (docs/source_contracts.json)—which you can run automatically inside .github/workflows/ci.yml
import json
from pathlib import Path
from ingestion.validation.contracts import (
    AirbnbCalendarContract,
    AirbnbListingContract,
    AutobahnContract,
    HolidayContract,
    TrafficFlowContract,
    WeatherContract,
)

CONTRACTS = [
    HolidayContract,
    WeatherContract,
    TrafficFlowContract,
    AutobahnContract,
    AirbnbListingContract,
    AirbnbCalendarContract,
]

def export_contracts(output_path: str = "docs/source_contracts.json") -> None:
    catalog = {
        model.__name__: model.model_json_schema()
        for model in CONTRACTS
    }
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    Path(output_path).write_text(json.dumps(catalog, indent=2))
    print(f"Exported {len(CONTRACTS)} source contracts to {output_path}")

if __name__ == "__main__":
    export_contracts()
