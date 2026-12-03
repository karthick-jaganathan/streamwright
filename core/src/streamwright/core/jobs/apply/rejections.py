#!/usr/bin/env python
# /*************************************************************************
# * Copyright 2026 Karthick Jaganathan
# *
# * Licensed under the Apache License, Version 2.0 (the "License");
# * you may not use this file except in compliance with the License.
# * You may obtain a copy of the License at
# *
# * https://www.apache.org/licenses/LICENSE-2.0
# *
# * Unless required by applicable law or agreed to in writing, software
# * distributed under the License is distributed on an "AS IS" BASIS,
# * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# * See the License for the specific language governing permissions and
# * limitations under the License.
# **************************************************************************/
"""
What an apply output's rejected rows mean for its batch, once its error rules have tagged them (runtime.error_rules):
an outcome's `result` is {tag, then, error}; a rule's then: fail stops the output at once; rows no rule matched under
on_row_error: fail fail the batch after every row was sent; rows let through (then: continue) above error_threshold,
out of the rows not ignored, fail it too.
"""

from streamwright.core.jobs.apply.errors import RowsRejectedError
from streamwright.core.runtime.apply import FAILED
from streamwright.core.runtime.error_rules import UNCLASSIFIED

__all__ = ["judge", "stopping", "then_of"]


def then_of(outcome):
    """What a rejected row's outcome does (ignore, continue, fail); None for an applied row."""
    return outcome[2].get("then") if outcome[1] == FAILED and isinstance(outcome[2], dict) else None


def stopping(outcomes):
    """The first outcome an error rule fails the batch with (then: fail of a rule, not the on_row_error fallback)."""
    return next((outcome for outcome in outcomes if then_of(outcome) == "fail"
                 and outcome[2].get("tag") != UNCLASSIFIED), None)


def judge(call, batch_id, results, stop, *, unsent):
    """
    Raises RowsRejectedError when the output's rejected rows fail the batch: a rule's then: fail (the output
    stopped at once), rows no rule matched under on_row_error: fail (after every row was sent, as the good ones
    are applied), or rows let through (then: continue) above error_threshold, out of the rows not ignored.
    """
    listed = "`streamwright state show --url URL %s` lists the rows" % batch_id
    if stop is not None:
        raise RowsRejectedError("output %s of batch %s: a row was rejected with error rule %s (then: fail): %s%s; "
                                "the output stopped, %d row(s) not sent stay pending; %s" % (
                                    call.output, batch_id, stop[2]["tag"], "%s: " % stop[3] if stop[3] else "",
                                    stop[4] or "", unsent, listed), batch_id)
    failing = sum(1 for outcome in results if then_of(outcome) == "fail")
    if failing:
        raise RowsRejectedError("output %s of batch %s: %d row(s) were rejected (%son_row_error: fail); %s" % (
            call.output, batch_id, failing, "no error rule matched them, " if call.rules else "", listed),
            batch_id)
    passed = sum(1 for outcome in results if then_of(outcome) == "continue")
    considered = len(results) - sum(1 for outcome in results if then_of(outcome) == "ignore")
    if call.over_threshold(passed, considered):
        raise RowsRejectedError("output %s of batch %s: %d row(s) were rejected, above error_threshold %s (of %d "
                                "row(s) not ignored); %s" % (call.output, batch_id, passed, call.error_threshold,
                                                             considered, listed), batch_id)
