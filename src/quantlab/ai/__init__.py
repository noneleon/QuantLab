"""AI assistants behind a permissioned tool gateway (AI-*, DEC-0011, DEC-0038).

Assistants can read project context and propose strategy file changes. They hold no trading, credential,
risk-write
or delete capability: this package may not import oms, brokers, risk, portfolio or the secret store
(import-linter
contract), and API keys are handed in by the composition root.
"""
