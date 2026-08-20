from functools import lru_cache
from pathlib import Path
from typing import Self

import yaml
from pydantic import BaseModel, Field, field_validator


class UpstreamConfig(BaseModel):
    host: str
    port: int = Field(ge=1, le=65535)


class TimeoutConfig(BaseModel):
    connect_ms: int = Field(gt=0)
    read_ms: int = Field(gt=0)
    write_ms: int = Field(gt=0)
    total_ms: int = Field(gt=0)


class LimitConfiguration(BaseModel):
    max_client_conns: int = Field(gt=0)
    max_conns_per_upstream: int = Field(gt=0)


class LogConfiguration(BaseModel):
    level: str = "info"


class AppConfig(BaseModel):
    listen: str
    # min_length=1: cycle() по пустому списку и raise None в forward() — see client_handler
    upstreams: list[UpstreamConfig] = Field(min_length=1)
    timeouts: TimeoutConfig
    limits: LimitConfiguration
    logging: LogConfiguration

    @field_validator("listen")
    @classmethod
    def _listen_format(cls, v: str) -> str:
        # ponytail: IPv6 ("[::1]:8080") не поддержан — падаем здесь, а не в рантайме
        host, sep, port = v.partition(":")
        if not sep or not host or not port.isdigit() or not 1 <= int(port) <= 65535:
            raise ValueError("listen must be 'host:port' with port 1-65535")
        return v

    @classmethod
    def load_config(cls, file_name: str = "config.yaml") -> Self:
        with Path(file_name).open("r") as f:
            return cls.model_validate(yaml.safe_load(f))

    @property
    def host(self) -> str:
        return self.listen.split(":")[0]

    @property
    def port(self) -> int:
        return int(self.listen.split(":")[1])


@lru_cache(maxsize=1)
def get_config() -> AppConfig:
    # Лениво: импорт proxy.config не читает config.yaml из CWD.
    return AppConfig.load_config()
