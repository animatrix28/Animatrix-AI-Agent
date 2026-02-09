# database.py
import os
from dotenv import load_dotenv
from sqlalchemy import create_engine, Column, String, Float, ForeignKey, DateTime, func
from sqlalchemy.orm import sessionmaker, declarative_base, relationship
import pymongo

load_dotenv()

# --- PostgreSQL (Supabase) Setup ---
POSTGRES_URL = os.getenv('POSTGRES_URL')

# Create the base engine
engine = create_engine(POSTGRES_URL)

# Create a session factory
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)

# Create a base class for our models
Base = declarative_base()

# Define the 'products' table model
class Product(Base):
    __tablename__ = "products"

    id = Column(String, primary_key=True, index=True) # e.g., "iphone-15"
    name = Column(String, index=True)
    category = Column(String, nullable=True)
    ai_feature_summary = Column(String, nullable=True)
    ai_review_summary = Column(String, nullable=True)
    ai_sentiment_score = Column(Float, nullable=True)
    best_price = Column(String, nullable=True) # Storing as string for format "e.g., $799.99"
    best_price_url = Column(String, nullable=True)

    # This creates the link to the 'product_sources' table
    sources = relationship("ProductSource", back_populates="product")

# Define the 'product_sources' table model
class ProductSource(Base):
    __tablename__ = "product_sources"

    id = Column(String, primary_key=True, default=lambda: str(uuid.uuid4())) # Auto-generates a unique ID
    product_id = Column(String, ForeignKey("products.id"), index=True)
    source_name = Column(String)
    url = Column(String)
    current_price = Column(String, nullable=True)
    last_checked = Column(DateTime(timezone=True), server_default=func.now())

    # This links back to the 'products' table
    product = relationship("Product", back_populates="sources")

# Function to create all tables in the database
def init_db():
    print("Initializing database...")
    Base.metadata.create_all(bind=engine)
    print("Database initialized.")

# --- MongoDB (Atlas) Setup ---
MONGO_URL = os.getenv('MONGO_URL')
mongo_client = pymongo.MongoClient(MONGO_URL)
mongo_db = mongo_client.get_database("animatrix_reviews") # Database name
reviews_collection = mongo_db.get_collection("raw_reviews") # Collection name

print("Database connections established.")