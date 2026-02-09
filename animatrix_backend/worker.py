# worker.py
import os
import time
import uuid
from celery import Celery
from dotenv import load_dotenv
from serpapi import GoogleSearch
from sqlalchemy.orm import sessionmaker
# ... other imports ...
import requests
import datetime
from bs4 import BeautifulSoup
from database import reviews_collection # Import the MongoDB collection


# Import our database models and session factory
from database import Product, ProductSource, engine, SessionLocal, reviews_collection

# --- INITIALIZATION ---
load_dotenv()

celery_app = Celery(
    'worker',
    broker=os.getenv('REDIS_URL'),
    backend=os.getenv('REDIS_URL')
)

# Load ScraperAPI key
SCRAPERAPI_KEY = os.getenv('SCRAPERAPI_KEY')

# Load SerpApi key
SERPAPI_KEY = os.getenv('SERPAPI_KEY')
if not SERPAPI_KEY:
    print("FATAL ERROR: SERPAPI_KEY not found in .env file")
    # In a real app, you'd stop the worker from starting

# --- DATABASE HELPER ---
# This creates a database session for our task
def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

# --- TEST TASK (We can keep it for testing) ---
@celery_app.task(name="tasks.add")
def add(x, y):
    print(f"WORKER: Received add task for {x} + {y}")
    time.sleep(1) # Shortened wait
    result = x + y
    print(f"WORKER: Task complete. Result: {result}")
    return result

# --- TASK 2: FIND PRODUCT SOURCES ---
@celery_app.task(name="tasks.find_product_sources")
def find_product_sources(product_id, query):
    """
    Task to find product sources using SerpApi and save them.
    """
    print(f"WORKER: Received task find_product_sources for query: {query}")
    
    # --- 1. Create/Find the main product entry ---
    db = next(get_db()) # Get a database session
    
    # Check if this product already exists
    product = db.query(Product).filter(Product.id == product_id).first()
    
    if not product:
        # It's a new product, so let's create the main entry
        print(f"Creating new product entry for id: {product_id}")
        product = Product(
            id=product_id,
            name=query, # We'll use the query as the name for now
            category="Uncategorized" # We can improve this later
        )
        db.add(product)
        db.commit()
    else:
        print(f"Product {product_id} already exists. Fetching new sources.")

    # --- 2. Call SerpApi to find sources ---
    try:
        print("Calling SerpApi...")
        params = {
            "api_key": SERPAPI_KEY,
            "engine": "google_shopping",
            "q": query,
            "num": 10 # Get 10 results
        }
        search = GoogleSearch(params)
        results = search.get_dict()
        
        #DEBUG
        if "error" in results:
            print(f"!!! SERPAPI ERROR: {results['error']} !!!")
            db.close()
            return "Task failed due to SerpApi error"
        #DEBUG
        shopping_results = results.get("shopping_results", [])
        
        #DEBUG
        print(f"\n--- SERPAPI DEBUG ---")
        print(f"Found {len(shopping_results)} shopping results.")
        print(shopping_results) # This will print the raw data
        print(f"--- END DEBUG ---\n")
        #DEBUG
        
        if not shopping_results:
            print("SerpApi returned no results.")
            db.close()
            return f"No shopping results found for {query}"

        # --- 3. Save sources to the database ---
        sources_added = 0
        for item in shopping_results[:2]: # Limit to first 5 results
            source_name = item.get("source")
            source_url = item.get("product_link")
            source_price = item.get("price")

            if not source_name or not source_url:
                continue # Skip if missing essential data

            # Check if this exact source URL is already in our db for this product
            exists = db.query(ProductSource).filter(
                ProductSource.product_id == product_id,
                ProductSource.url == source_url
            ).first()

            # if not exists:
            #     print(f"Adding new source: {source_name} - {source_price}")
            #     new_source = ProductSource(
            #         id=str(uuid.uuid4()), # Generate a unique ID
            #         product_id=product_id,
            #         source_name=source_name,
            #         url=source_url,
            #         current_price=source_price
            #     )
            #     db.add(new_source)
            #     sources_added += 1
            # ... inside find_product_sources ...

            if not exists:
                # 1. Generate the ID for the new source
                new_source_id = str(uuid.uuid4())

                print(f"Adding new source: {source_name} - {source_price}")
                new_source = ProductSource(
                    id=new_source_id, # Use the ID we just made
                    product_id=product_id,
                    source_name=source_name,
                    url=source_url,
                    current_price=source_price
                )
                db.add(new_source)
                sources_added += 1

                # 2. !! CHAIN THE NEXT TASK !!
                # Trigger the scrape_reviews task for this new URL
                print(f"Triggering scrape_reviews for new source: {source_url}")
                scrape_reviews.delay(new_source_id, product_id, source_url)

            else:
                # (Optional) We found this URL, but maybe we want to re-scrape it
                # This is part of Task 6 (refreshing), so we'll skip for now.
                pass

            # ... loop continues ...
        
        db.commit() # Save all new sources to the database
        print(f"Successfully added {sources_added} new sources.")
        
    except Exception as e:
        print(f"Error during SerpApi search or DB save: {e}")
        db.rollback() # Rollback any partial changes
    finally:
        db.close() # Always close the session

    # --- 4. Trigger the next tasks (Scraping & Analysis) ---
    # We will add these tasks later.
    # For now, the task just finishes.
    
    # print(f"Triggering scrape_reviews for {product_id}")
    # scrape_reviews.delay(product_id)

    return f"Task find_product_sources complete for {query}. Added {sources_added} sources."

# --- TASK 3: SCRAPE A SINGLE URL (USING JS RENDERING) ---
@celery_app.task(name="tasks.scrape_reviews")
def scrape_reviews(source_id, product_id, url):
    """
    Task to scrape reviews from a single product URL.
    We pass the Google redirect URL directly to ScraperAPI
    and use 'render=true' to execute JavaScript and get the final page.
    """
    print(f"WORKER: Received task scrape_reviews for (redirect) URL: {url}")

    # Construct the new URL to call ScraperAPI with JS rendering
    scraperapi_url = f"http://api.scraperapi.com?api_key={SCRAPERAPI_KEY}&url={url}&render=true"

    try:
        # We are calling ScraperAPI and asking IT to load the page in
        # a real browser and follow all JS redirects.
        # This can be slow, so we use a very long timeout.
        print(f"Calling ScraperAPI with render=true for: {url}")
        response = requests.get(scraperapi_url, timeout=120) # 2-minute timeout
        
        if response.status_code != 200:
            print(f"Failed to fetch {url} via ScraperAPI. Status code: {response.status_code}")
            print(f"Response text: {response.text}")
            return f"Failed: Status code {response.status_code}"

        # The 'response.text' is now the FINAL HTML from the real store's page
        soup = BeautifulSoup(response.text, 'lxml')
        
        if soup.title:
            print(f"--- Scraped page title: {soup.title.string.strip()} ---")
        else:
            print("--- Page has no title ---")

        # --- THIS IS THE PART YOU MUST CUSTOMIZE (Still fake for now) ---
        # We are still looking for Amazon's selector, so this will fail.
        # But we will prove the scraping pipeline works.
        # review_elements = soup.find_all('div', {'data-hook': 'review-body'})
        review_elements = []
        
        if "amazon.com" in url or "amzn.to" in url:
            # 1. Amazon Selector (The one we were using, but fixed)
            # We will use this as a fallback for now.
            review_elements = soup.find_all('div', {'data-hook': 'review-body'})

        elif "bestbuy.com" in url:
            # 2. Best Buy Selector
            # Reviews on Best Buy are often contained in a div with this class
            review_elements = soup.find_all('div', {'class': 'review-item-content'})

        elif "walmart.com" in url:
            # 3. Walmart Selector (Placeholder for now)
            # Finding the review div
            review_elements = soup.find_all('div', {'class': 'w-80 w-100-l review-text'})

        elif "target.com" in url:
             # 4. Target Selector (Placeholder)
            review_elements = soup.find_all('div', {'class': 'styles__ReviewText-sc-...' }) # Placeholder for Target's JS

        else:
            print(f"Skipping scrape: No selector defined for domain in {url}")
            return "No selector defined for this domain."
        
        if not review_elements:
            print("No reviews found with the current selector (data-hook: review-body).")
            return "No review elements found."
    
        reviews_saved = 0
        for review in review_elements:
            review_text = review.text.strip()
            if review_text:
                reviews_collection.insert_one({
                    'product_id': product_id,
                    'source_id': source_id,
                    'source_url': url, # We can save the original redirect URL
                    'text': review_text,
                    'scraped_at': datetime.datetime.now(datetime.timezone.utc)
                })
                reviews_saved += 1
        
        print(f"Successfully saved {reviews_saved} reviews from {url}")
        return f"Saved {reviews_saved} reviews."
        
    except requests.exceptions.RequestException as e:
        # This will catch timeouts
        print(f"Error scraping {url}: {e}")
        return f"Failed: Request Exception {e}"
    except Exception as e:
        print(f"An unknown error occurred while scraping {url}: {e}")
        return f"Failed: Unknown Error {e}"