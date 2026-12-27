# cairn-workflow-types

Owns the shared execution, job, run, and turn states and the workflow publication handle. The workflow core consumes these definitions directly, and `cairn-domain` re-exports them. Keep this crate independent of `cairn-common` so the workflow model builds against production types without compiling the host infrastructure.
