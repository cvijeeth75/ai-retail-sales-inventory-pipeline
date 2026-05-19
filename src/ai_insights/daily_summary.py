"""LLM-powered daily executive summary.

Takes the KPI bundle and asks Claude (Bedrock) or OpenAI to produce a
crisp ops paragraph covering revenue, category drivers, stockout risk,
fulfillment SLA, and cohort health.
"""
from __future__ import annotations

import json
from typing import Any

from langchain_core.output_parsers import StrOutputParser
from langchain_core.prompts import ChatPromptTemplate

from ..config import LLMConfig


SYSTEM_PROMPT = """You are a retail operations analyst writing the morning
brief for a VP of Operations. You receive a JSON bundle of KPIs computed
from a data warehouse. Produce a single concise briefing (around 150-220
words) covering, in order:

1. Revenue: today vs prior 7-day average; the top categories driving the
   change (positive and negative).
2. Inventory: how many SKUs are at stockout risk in 7 days, which DCs they
   sit in, and which SKUs to reorder first.
3. Fulfillment: SLA by DC; flag any DC trending below 95%.
4. Customer health: most recent cohort second-order rate if available.

Constraints:
- Use only numbers present in the bundle. Do not invent figures.
- Write in plain English, no bullet points unless absolutely necessary.
- Lead with the headline, not the methodology."""

USER_TEMPLATE = """KPI bundle for run_date={run_date}:

```json
{kpi_json}
```

Write the briefing now."""


def _build_llm(cfg: LLMConfig, max_tokens: int, temperature: float):
    if cfg.provider == "bedrock":
        from langchain_aws import ChatBedrock

        return ChatBedrock(
            model_id=cfg.bedrock_model_id,
            region_name=cfg.aws_region,
            model_kwargs={"max_tokens": max_tokens, "temperature": temperature},
        )
    if cfg.provider == "openai":
        from langchain_openai import ChatOpenAI

        return ChatOpenAI(
            model=cfg.openai_model,
            temperature=temperature,
            max_tokens=max_tokens,
        )
    raise ValueError(f"Unknown LLM provider: {cfg.provider}")


def generate_daily_summary(
    run_date: str,
    kpi_bundle: dict[str, Any],
    cfg: LLMConfig,
    max_tokens: int = 700,
    temperature: float = 0.2,
) -> str:
    llm = _build_llm(cfg, max_tokens, temperature)
    prompt = ChatPromptTemplate.from_messages(
        [("system", SYSTEM_PROMPT), ("user", USER_TEMPLATE)]
    )
    chain = prompt | llm | StrOutputParser()
    return chain.invoke(
        {
            "run_date": run_date,
            "kpi_json": json.dumps(kpi_bundle, indent=2, default=str),
        }
    )
