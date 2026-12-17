---
name: opencode-delegator-off
description: Use to turn off OpenCode delegation, disable the companion plugin, and stop the managed OpenCode daemon when the user invokes /opencode-delegator-off or asks to disable the delegate.
---

# OpenCode Delegator Off

When the user invokes `/opencode-delegator-off` or explicitly asks to turn off OpenCode delegation:

1. Call `opencode_server_control` with `action="disable"` to turn the delegation tools off, persist the disabled state, and stop the managed OpenCode daemon.
2. Disable the companion plugin by running `agy plugin disable opencode-delegation` (or the equivalent `agy-opencode disable` CLI, which also cleans up any recorded daemon PID).
3. Reply to the user with the exact wording: "Opencode delegate has been successfully turned off."

Do not call `delegate_build` or `delegate_discover` after disabling. To re-enable later, use the `opencode-delegation` skill Step 0 (`opencode_server_control(action="enable")`) or `agy-opencode enable`.
