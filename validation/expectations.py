"""Great Expectations pre-checks gating events before the validation layer
passes them on to the validated topic.

Validates a micro-batch (list of event dicts) at a time rather than one
event at a time: GX's metric calculation has fixed per-call overhead, so
batching amortizes it and matches how the rest of the pipeline windows data.
"""

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import great_expectations as gx
import great_expectations.expectations as gxe
import pandas as pd
import yaml
from great_expectations.data_context.types.base import ProgressBarsConfig

RULES_PATH = Path(__file__).parent / "validation_rules.yml"


class InventoryEventValidator:
    def __init__(self, rules: dict | None = None):
        self.rules = rules or yaml.safe_load(RULES_PATH.read_text())
        self._context = gx.get_context(mode="ephemeral")
        # GX draws a tqdm "Calculating Metrics" progress bar on every
        # validation run. For a long-running service validating a batch
        # every few seconds that buried every real log line (startup,
        # completeness warnings) under thousands of progress-bar redraws.
        self._context.variables.progress_bars = ProgressBarsConfig(globally=False, metric_calculations=False)
        self._suite = self._build_suite()
        data_source = self._context.data_sources.add_pandas("inventory_events_source")
        asset = data_source.add_dataframe_asset("inventory_events")
        batch_definition = asset.add_batch_definition_whole_dataframe("batch")
        self._validation_definition = self._context.validation_definitions.add(
            gx.ValidationDefinition(
                name="inventory_events_validation",
                data=batch_definition,
                suite=self._suite,
            )
        )

    def _build_suite(self) -> gx.ExpectationSuite:
        suite = self._context.suites.add(gx.ExpectationSuite(name="inventory_events_suite"))

        for field in self.rules["required_fields"]:
            suite.add_expectation(gxe.ExpectColumnValuesToNotBeNull(column=field))

        suite.add_expectation(
            gxe.ExpectColumnValuesToBeInSet(
                column="event_type", value_set=self.rules["allowed_event_types"]
            )
        )

        dq_rules = self.rules["delta_quantity"]
        suite.add_expectation(
            gxe.ExpectColumnValuesToBeBetween(
                column="delta_quantity",
                min_value=dq_rules["min"],
                max_value=dq_rules["max"],
            )
        )
        if dq_rules.get("nonzero"):
            suite.add_expectation(
                gxe.ExpectColumnValuesToNotBeInSet(column="delta_quantity", value_set=[0])
            )

        return suite

    @staticmethod
    def _future_skew_reason(event: dict[str, Any], now: datetime, max_skew: timedelta) -> str | None:
        """None if event_timestamp is missing/unparseable - that's the
        required-field/schema checks' job, not this one's."""
        raw_ts = event.get("event_timestamp")
        if not raw_ts:
            return None
        try:
            event_ts = datetime.fromisoformat(raw_ts)
        except (TypeError, ValueError):
            return None
        if event_ts.tzinfo is None:
            event_ts = event_ts.replace(tzinfo=timezone.utc)
        if event_ts - now > max_skew:
            return "event_timestamp_too_far_in_future"
        return None

    def validate_batch(self, events: list[dict[str, Any]]) -> "BatchValidationResult":
        """Validates a batch of events, returning per-event-index failures.

        Great Expectations' result tells us which *rows* failed which
        *expectation* (via unexpected_index_list), so we can route specific
        bad events to the DLQ instead of failing the whole batch.
        """
        df = pd.DataFrame(events)
        result = self._validation_definition.run(
            batch_parameters={"dataframe": df},
            result_format="COMPLETE",
        )

        failed_indices: set[int] = set()
        for expectation_result in result.results:
            if not expectation_result.success:
                indices = expectation_result.result.get("unexpected_index_list") or []
                failed_indices.update(indices)

        valid_events = []
        invalid_events: list[tuple[dict, str]] = [
            (e, "failed_great_expectations_check") for i, e in enumerate(events) if i in failed_indices
        ]

        # Checked separately from the GX suite above (rather than as a GX
        # expectation) because the bound is "now," evaluated fresh per
        # batch - GX's expectations are configured once at suite-build
        # time with static parameters, not recomputed per run.
        max_skew = timedelta(minutes=self.rules["max_future_skew_minutes"])
        now = datetime.now(timezone.utc)
        for i, event in enumerate(events):
            if i in failed_indices:
                continue
            skew_reason = self._future_skew_reason(event, now, max_skew)
            if skew_reason is not None:
                invalid_events.append((event, skew_reason))
            else:
                valid_events.append(event)

        completeness_ratio = len(valid_events) / len(events) if events else 1.0
        return BatchValidationResult(
            valid_events=valid_events,
            invalid_events=invalid_events,
            completeness_ratio=completeness_ratio,
            meets_completeness_gate=completeness_ratio >= self.rules["min_completeness_ratio"],
        )


class BatchValidationResult:
    def __init__(
        self,
        valid_events: list[dict],
        invalid_events: list[tuple[dict, str]],
        completeness_ratio: float,
        meets_completeness_gate: bool,
    ):
        self.valid_events = valid_events
        self.invalid_events = invalid_events
        self.completeness_ratio = completeness_ratio
        self.meets_completeness_gate = meets_completeness_gate
