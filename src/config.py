"""Configuration loader."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml
from dotenv import load_dotenv

load_dotenv()


@dataclass
class DBConfig:
    host: str = os.getenv("POSTGRES_HOST", "localhost")
    port: int = int(os.getenv("POSTGRES_PORT", "5432"))
    db: str = os.getenv("POSTGRES_DB", "retail_dw")
    user: str = os.getenv("POSTGRES_USER", "retail")
    password: str = os.getenv("POSTGRES_PASSWORD", "retail_dev_pw")

    @property
    def sqlalchemy_url(self) -> str:
        return (
            f"postgresql+psycopg2://{self.user}:{self.password}"
            f"@{self.host}:{self.port}/{self.db}"
        )

    @property
    def jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.host}:{self.port}/{self.db}"


@dataclass
class LLMConfig:
    provider: str = os.getenv("LLM_PROVIDER", "bedrock")
    aws_region: str = os.getenv("AWS_REGION", "us-east-1")
    bedrock_model_id: str = os.getenv(
        "BEDROCK_MODEL_ID", "anthropic.claude-3-5-sonnet-20241022-v2:0"
    )
    openai_api_key: str = os.getenv("OPENAI_API_KEY", "")
    openai_model: str = os.getenv("OPENAI_MODEL", "gpt-4o-mini")


@dataclass
class PipelineConfig:
    raw: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_yaml(cls, path: str | Path) -> "PipelineConfig":
        with open(path, "r") as fh:
            return cls(raw=yaml.safe_load(fh))

    def get(self, key: str, default: Any = None) -> Any:
        return self.raw.get(key, default)


def load_all(yaml_path: str | Path) -> tuple[PipelineConfig, DBConfig, LLMConfig]:
    return PipelineConfig.from_yaml(yaml_path), DBConfig(), LLMConfig()
