import os
from pydantic_settings import BaseSettings
from pydantic import ConfigDict, Field

class Settings(BaseSettings):
    gemini_api_key: str = Field(default_factory=lambda: os.getenv("GEMINI_API_KEY", ""))
    spark_master: str = "local[*]"
    spark_app_name: str = "AgenticDataPipeline"
    spark_memory: str = "2g"
    model_version: str = "gemini-2.5-pro"
    max_sql_attempts: int = 3

    def __init__(self, **data):
        # Override to get GEMINI_API_KEY from env if not in data
        if "gemini_api_key" not in data:
            gemini_key = os.getenv("GEMINI_API_KEY")
            if gemini_key:
                data["gemini_api_key"] = gemini_key
        super().__init__(**data)

    model_config = ConfigDict(env_file=".env")
