from pydantic_settings import BaseSettings
from pydantic import ConfigDict, Field

class Settings(BaseSettings):
    gemini_api_key: str = Field(..., validation_alias="GEMINI_API_KEY")
    spark_master: str = "local[*]"
    spark_app_name: str = "AgenticDataPipeline"
    spark_memory: str = "2g"
    model_version: str = "gemini-2.5-pro"
    max_sql_attempts: int = 3

    model_config = ConfigDict(env_file=".env")
