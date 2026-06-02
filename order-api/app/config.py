from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    app_name: str = "order-api"
    kafka_bootstrap_servers: str = "kafka:9092"
    orders_topic: str = "orders.created"


settings = Settings()
