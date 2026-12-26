# AGENTS.md

This file applies inside `QuantConnect.InteractiveBrokersBrokerage/`. Read `../Docs/fork-notes.md` for the detailed mechanism reference.

## Purpose

- This IBKR submodule contains intentional initialization and session-model changes used by the parent trading system.
- Do not assume upstream IBKR brokerage behavior is identical to this checkout.

## Key Runtime Differences

- `ib-client-id` is configurable and is threaded through brokerage creation, connection, execution filtering, and order placement.
- QuantConnect account validation is disabled by default unless explicitly enabled by config.
- IB Gateway automation is optional and remote-gateway mode is supported. Reconnect and restart logic must not assume a local `IBAutomater` lifecycle or automatic weekly restart.
- If `eConnect` blocks for 60 seconds the adapter logs a critical error and exits the host with code 1. Check Gateway connectivity, open orders and positions before restarting.

## Working Guidance

- Verify the configured client ID and Gateway ownership against the deployment context.
- When debugging live-trading connectivity, distinguish between:
  - transport/session issues
  - client-ID conflicts
  - remote-gateway vs local-automater deployment mode
- Keep long-form mechanism explanations in `../Docs/fork-notes.md`; keep this file focused on operational assumptions.
