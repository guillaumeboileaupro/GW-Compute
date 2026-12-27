---
name: gw-compute-domain-development
description: Develop and qualify GW-Compute interfaces and domain functionality.
---

# Domain development

Distributed scientific workload planning and execution on Linux using Rust.

Read SPECIFICATIONS.md and ARCHITECTURE.md. Identify the interface and fixture affected by the task, implement the smallest complete change, test valid inputs and invalid boundaries, then document numerical or resource evidence when relevant. Run the repository checks in AGENTS.md.

## Domain workflow

Own distributed execution, resource requests, task states and data movement. Scientific libraries provide tasks and artifacts; the engine does not define physics.

Use the implementation checkpoint in TODO.md and its acceptance evidence in DEV_PLAN.md. Establish a minimal independent fixture, then implement the selected capability. For computational changes, measure precision, memory and runtime on representative inputs. Keep documentation and test status synchronized.
