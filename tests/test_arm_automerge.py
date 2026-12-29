"""Check the branch filter on the arm-automerge workflow trigger."""

from __future__ import annotations

import re
from pathlib import Path

_WORKFLOW = Path(__file__).resolve().parents[1] / ".github/workflows/arm-automerge.yml"


def test_workflow_run_filters_to_release_branches() -> None:
    workflow = _WORKFLOW.read_text(encoding="utf-8")
    trigger = re.search(r"^  workflow_run:[^\n]*\n((?: {4}[^\n]*\n)+)", workflow, re.MULTILINE)
    assert trigger is not None, "arm-automerge workflow_run trigger is missing"
    assert re.search(
        r"""^    branches: *\[ *(['"])release-please--\*\*\1 *\](?: *#.*)? *$""",
        trigger[1],
        re.MULTILINE,
    ), 'arm-automerge workflow_run must filter to ["release-please--**"]'
