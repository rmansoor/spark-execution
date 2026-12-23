# Jira dashboard spec: Kettle on Spark and Databricks

The Jira tools available to the assistant cannot create dashboards or saved filters, so create the dashboard in the Jira UI. Everything it needs is below. The project is CWDI.

## Status (created 2026-12-17)

The dashboard exists: Kettle on Spark and Databricks (ID 10037), shared with project CWDI. It was created through the Jira REST API, because the assistant's Jira tools have no dashboard function.

| Saved filter | ID | Matches at creation |
|---|---|---|
| All work | 10105 | 73 |
| Open work | 10106 | 73 |
| Epics | 10107 | 10 |
| Spikes | 10108 | 6 |
| Licensing | 10109 | 8 |
| Phase 1 open | 10110 | 29 |
| Unassigned open | 10111 | 63 |
| Done in 14 days | 10112 | 0 |

Nine gadgets: open work, status pie chart, status by label (two-dimensional), created vs resolved (30 days), spikes, phase split by label, unassigned open work, done in the last 14 days, licensing. I could not open the dashboard in a browser, so check that each gadget shows data. If a gadget shows "not configured", open its settings and pick the filter. The "Blocked" and "Parked" filters below were not created (the first needs a plugin, the second has no items yet).

## Setup
1. The issues already exist (epics CWDI-251 to CWDI-260). Do not import the CSV again.
2. Every item carries the label `spark-databricks` and a label `phase-0` ... `phase-4` or `phase-Future`.
3. Create the saved filters below, then the dashboard **Kettle on Spark and Databricks** with the gadgets.

## Saved filters (JQL)

| Filter | JQL |
|---|---|
| All work | `project = CWDI AND labels = spark-databricks` |
| Open work | `project = CWDI AND labels = spark-databricks AND statusCategory != Done` |
| Epics | `project = CWDI AND labels = spark-databricks AND issuetype = Epic` |
| Spikes | `project = CWDI AND labels = spark-databricks AND issuetype = SPIKE` |
| Licensing | `project = CWDI AND labels = spark-databricks AND parent = CWDI-252` |
| Current phase | `project = CWDI AND labels = "phase-2" AND statusCategory != Done` |
| Blocked | `project = CWDI AND labels = spark-databricks AND (status = Blocked OR issueFunction in linkedIssuesOf("labels = spark-databricks", "is blocked by"))` (the second part needs a plugin; use the first part alone otherwise) |
| Unassigned | `project = CWDI AND labels = spark-databricks AND assignee is EMPTY AND statusCategory != Done` |
| Parked | `project = CWDI AND labels = "phase-Future"` |
| Done in 14 days | `project = CWDI AND labels = spark-databricks AND statusCategory = Done AND resolved >= -14d` |

## Gadgets

| Gadget | Configuration |
|---|---|
| Filter Results | Open work, columns: key, summary, status, assignee, labels |
| Pie Chart | "All work" by Status |
| Two-Dimensional Filter Statistics | "All work": rows = Epic/parent, columns = Status |
| Created vs Resolved Chart | "All work", 30 days, cumulative |
| Sprint Burndown or Version Report | If you run sprints: the sprint holding the current phase |
| Filter Results | Unassigned |
| Filter Results | Spikes (decisions that block phase 1 and 2) |
| Issue Statistics | "All work" by label (shows the phase split) |
| Filter Results | Done in 14 days |

## Reading the dashboard
- Phase 0 spikes CWDI-261 (Databricks bundle), CWDI-262 and CWDI-263 (standard mode) and CWDI-266 (executor license check) gate later phases. Keep them visible at the top.
- CWDI-252 (licensing) spans three repositories (kettle-license, issuer and portal, spark-execution). Track cross-repository work with links or a component per repository.
