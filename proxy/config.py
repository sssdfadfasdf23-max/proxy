from pathlib import Path
from typing import Self

import yaml
from pydantic import BaseModel


class UpstreamConfig(BaseModel):
    host: str
    port: int


class TimeoutConfig(BaseModel):
    connect_ms: int
    read_ms: int
    write_ms: int
    total_ms: int


class LimitConfiguration(BaseModel):
    max_client_conns: int
    max_conns_per_upstream: int

class LogConfiguration(BaseModel):
    level: str = "info"


class AppConfig(BaseModel):
    listen: str
    upstreams: list[UpstreamConfig]
    timeouts: TimeoutConfig
    limits: LimitConfiguration
    logging: LogConfiguration


    @classmethod
    def load_config(cls, file_name: str = "config.yaml") -> Self:
        with Path(file_name).open("r") as f:
            return AppConfig.model_validate(yaml.safe_load(f))

    @property
    def host(self) -> str:
        return self.listen.split(":")[0]

    @property
    def port(self) -> int:
        return int(self.listen.split(":")[1])


config = AppConfig.load_config()
