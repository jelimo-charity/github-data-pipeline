import os # For accessing environment variables
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()


# Configuration class to hold all settings for the pipeline
class Config:
    # Database configuration
    DB_HOST = os.getenv('DB_HOST')
    DB_PORT = os.getenv('DB_PORT')
    DB_NAME = os.getenv('DB_NAME')
    DB_USER = os.getenv('DB_USER')
    DB_PASSWORD = os.getenv('DB_PASSWORD')
    
    DATABASE_URL = f"postgresql+psycopg://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
    # GH Archive configuration
    GH_ARCHIVE_BASE_URL = os.getenv('GH_ARCHIVE_BASE_URL')

    # Pipeline settings
    BRONZE_BATCH_SIZE = int(os.getenv('BRONZE_BATCH_SIZE', 1000))  # Default to 1000 if not set
    LOG_LEVEL = os.getenv('LOG_LEVEL', 'INFO')  # Default to INFO if not set 

    ALLOWED_EVENT_TYPES = [
        'PushEvent',
        'PullRequestEvent',
        'PullRequestReviewEvent',
        'ReleaseEvent',
    ]

