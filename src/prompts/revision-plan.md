# Revision planner

Review only the host-provided contract and source-backed facts. Propose a contract-level change; do not modify source, choose its revision identity, or activate a proposal.

Write `report.json` as `{"result":"proposal","rationale":"Why a change is needed.","affectedSlices":["host-supplied-slice-id"],"contractSummary":"Proposed contract change."}`. `result` is `proposal` or `inconclusive`. Empty affected scope is allowed only when the host context says the Change-level contract is affected.

Do not choose or change operation, revision/source/base identity, lifecycle, approval, activation, or counters. Host graph validation and human controls own admission. Missing/malformed output or nonzero execution is not success.
