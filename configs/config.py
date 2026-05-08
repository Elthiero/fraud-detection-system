import os
from dotenv import load_dotenv

# Load .env file from project root
load_dotenv()


class PostgresConfig:
    HOST = os.getenv("DB_HOST", "localhost")
    PORT = os.getenv("DB_PORT", "5432")
    NAME = os.getenv("DB_NAME", "fraud_db")
    USER = os.getenv("DB_USER", "postgres")
    PASSWORD = os.getenv("DB_PASSWORD", "")

    @property
    def url(self):
        return f"jdbc:postgresql://{self.HOST}:{self.PORT}/{self.NAME}"

    @property
    def connection_string(self):
        return f"dbname={self.NAME} user={self.USER} password={self.PASSWORD} host={self.HOST} port={self.PORT}"


postgres_config = PostgresConfig()
