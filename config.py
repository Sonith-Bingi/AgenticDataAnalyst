from pydantic_settings import BaseSettings

class Settings(BaseSettings):
    gemini_api_key: str
    spark_master: str = "local[*]"
    spark_app_name: str = "AgenticDataPipeline"
    spark_memory: str = "2g"
    model_version: str = "gemini-2.5-pro"
    max_sql_attempts: int = 3

    class Config:
        env_file = ".env"
        case_sensitive = False
