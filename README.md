# NERTZ Spot Engine — Research Prototype

> Historical Python research into Bybit market metrics, strategy evaluation and a FastAPI control surface.

## Source map

| File | Purpose |
|---|---|
| `main.py` | Market ingestion, indicators, strategy and API lifecycle |
| `main_2.py` | Alternative historical engine implementation |
| `models.py` | Persistence models |

## Status and safety

This is a legacy prototype, not a customer-ready trading system. The source includes exchange integration and order-management logic. No current test suite or reproducible dependency manifest was identified in the source tree. Do not use production credentials or real capital. Review configuration, dependency versions and execution boundaries before running any code.
