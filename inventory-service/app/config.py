from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    app_name: str = "inventory-service"
    kafka_bootstrap_servers: str = "kafka:9092"
    orders_topic: str = "orders.created"
    consumer_group: str = "inventory-service"

    # dl topic for messages we can't process.
    dlt_topic: str = "orders.created.DLT"

    # results topic where reservation outcomes are published.
    results_topic: str = "orders.results"

    # retry policy for transient handler failures.
    retry_max_attempts: int = 3
    retry_base_delay: float = 0.5
    retry_max_delay: float = 10.0


settings = Settings()
