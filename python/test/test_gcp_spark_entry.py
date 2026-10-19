#     Copyright (C) 2023 The Chronon Authors.
#
#     Licensed under the Apache License, Version 2.0 (the "License");
#     you may not use this file except in compliance with the License.
#     You may obtain a copy of the License at
#
#         http://www.apache.org/licenses/LICENSE-2.0
#
#     Unless required by applicable law or agreed to in writing, software
#     distributed under the License is distributed on an "AS IS" BASIS,
#     WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#     See the License for the specific language governing permissions and
#     limitations under the License.
"""GcpRunner.spark_entry decides whether a job goes to Dataproc or the Spark Operator.

It is the single branch point for the Spark-on-K8s migration, so the cases that must not move --
Flink streaming above all -- are worth pinning explicitly rather than inferring from the
surrounding run() branches.
"""

import pytest

from ai.chronon.repo.gcp import (
    DATAPROC_ENTRY,
    GKE_SPARK_ENTRY,
    SPARK_K8S_ENABLED_ENV_VAR,
    SPARK_K8S_EXCLUDED_MODES,
    GcpRunner,
)

# Every mode Airflow or a developer can drive through the generic Spark branch of run().
SPARK_MODES = [
    "upload",
    "upload-to-kv",
    "backfill",
    "backfill-left",
    "backfill-final",
    "log-flattener",
    "build-comparison-table",
    "consistency-metrics-compute",
    "metadata-upload",
    "label-join",
    "source-job",
    "join-part-job",
    "merge-job",
    "stats-summary",
    "analyze",
    "compare",
    "metadata-export",
]


def _entry(mode, flag=None, monkeypatch=None):
    if flag is None:
        monkeypatch.delenv(SPARK_K8S_ENABLED_ENV_VAR, raising=False)
    else:
        monkeypatch.setenv(SPARK_K8S_ENABLED_ENV_VAR, flag)
    runner = GcpRunner.__new__(GcpRunner)  # __init__ demands a full arg dict; only mode is read
    runner.mode = mode
    return runner.spark_entry


@pytest.mark.parametrize("mode", SPARK_MODES)
def test_every_spark_mode_is_diverted_when_enabled(mode, monkeypatch):
    assert _entry(mode, "true", monkeypatch) == GKE_SPARK_ENTRY


@pytest.mark.parametrize("mode", sorted(SPARK_K8S_EXCLUDED_MODES))
def test_streaming_is_never_diverted(mode, monkeypatch):
    """streaming is Flink, not Spark: diverting it would submit a Flink job to the Spark Operator."""
    assert _entry(mode, "true", monkeypatch) == DATAPROC_ENTRY


@pytest.mark.parametrize("mode", SPARK_MODES + sorted(SPARK_K8S_EXCLUDED_MODES))
def test_default_is_dataproc_without_the_flag(mode, monkeypatch):
    assert _entry(mode, None, monkeypatch) == DATAPROC_ENTRY


@pytest.mark.parametrize("flag", ["1", "true", "TRUE", " yes ", "Yes"])
def test_truthy_spellings_enable_the_operator(flag, monkeypatch):
    assert _entry("upload", flag, monkeypatch) == GKE_SPARK_ENTRY


@pytest.mark.parametrize("flag", ["", "false", "0", "no", "off", "maybe"])
def test_everything_else_stays_on_dataproc(flag, monkeypatch):
    """Only an explicit truthy value opts in; an unrecognised value must not enable it."""
    assert _entry("upload", flag, monkeypatch) == DATAPROC_ENTRY
