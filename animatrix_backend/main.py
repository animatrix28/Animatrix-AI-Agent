# main.py
import os
from fastapi import FastAPI
from dotenv import load_dotenv
from pydantic import BaseModel # Used for data validation

# Import our database models and session factory
from database import Product, ProductSource, SessionLocal

# Import our worker tasks
from worker import find_product_sources, add

# --- INITIALIZATION ---
load_dotenv()
app = FastAPI(title="Animatrix API")

# --- DATABASE HELPER ---
# This creates a database session for our API endpoint
def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

# --- API MODELS ---
# This tells FastAPI what our response data will look like
class ProductResponse(BaseModel):
    id: str
    name: str
    category: str | None = None
    ai_feature_summary: str | None = None
    ai_review_summary: str | None = None
    ai_sentiment_score: float | None = None
    best_price: str | None = None
    best_price_url: str | None = None

    class Config:
        orm_mode = True # This tells pydantic to read data from ORM models

# --- API ENDPOINTS ---
@app.get("/")
def read_root():
    return {"message": "Welcome to the Animatrix API!"}

@app.get("/search", response_model=dict) # We'll return a dictionary
def search_product(q: str):
    """
    This is the main endpoint the user's browser will call.
    It queries our database first.
    """
    print(f"API: Received search for: {q}")
    
    # 1. Create the product_id from the query
    product_id = q.lower().strip().replace(" ", "-")
    
    # 2. Check our database for this product
    db = next(get_db())
    product = db.query(Product).filter(Product.id == product_id).first()
    db.close()
    
    if product and product.ai_review_summary:
        # 3. CASE 1: Product exists AND is fully analyzed
        print(f"Found '{product.name}' in database. Returning data.")
        return {
            "status": "found",
            "data": ProductResponse.from_orm(product).dict()
        }
    else:
        # 4. CASE 2: Product is new or still processing
        print(f"Product not in DB or not analyzed. Triggering worker.")
        
        # This is the magic!
        # Send the job to our worker.
        find_product_sources.delay(product_id, q)
        
        # 5. Instantly tell the frontend "we're on it"
        return {
            "status": "processing",
            "message": "This product hasn't been analyzed yet. Please check back in 2-3 minutes."
        }

@app.get("/test-task")
def run_test_task():
    """Test endpoint for the 'add' task."""
    print("API: Received request for /test-task")
    task = add.delay(5, 5)
    return {
        "message": "Test task started!",
        "task_id": task.id
    }