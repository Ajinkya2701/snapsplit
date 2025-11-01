import uvicorn
import os
import uuid
import shutil
import json
from fastapi import FastAPI, Request, File, UploadFile, HTTPException
from fastapi.responses import HTMLResponse, RedirectResponse, FileResponse
from fastapi.templating import Jinja2Templates
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

# Import our master logic functions and Redis connection
# Note: This import should be relative if the files are in the same directory, 
# but we use absolute for simplicity in the environment.
from master_logic import db, split_image, start_consumer_threads, OUTPUT_DIR 

# --- App Setup ---
app = FastAPI(title="Distributed Image Processor")

# Setup for serving static files (like processed images)
os.makedirs(OUTPUT_DIR, exist_ok=True)
# This makes the "processed_images" folder available at the URL "/static"
app.mount("/static", StaticFiles(directory=OUTPUT_DIR), name="static")

# Setup for file uploads
UPLOAD_FOLDER = 'uploads'
os.makedirs(UPLOAD_FOLDER, exist_ok=True)

# Setup for HTML templates
templates = Jinja2Templates(directory="templates")

# --- Background Task Startup ---
@app.on_event("startup")
def on_startup():
    # Start the Kafka consumer threads in the background
    start_consumer_threads()

# --- HTML Web UI Endpoints ---

@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    """Serves the main image upload page."""
    return templates.TemplateResponse("index.html", {"request": request})

@app.post("/upload", response_class=RedirectResponse)
async def handle_upload(file: UploadFile = File(...)):
    """
    Handles the image upload, triggers splitting, and produces tasks to Kafka.
    """
    try:
        if not file.filename:
            return RedirectResponse(url="/", status_code=303)
        
        job_id = str(uuid.uuid4())
        filename = f"{job_id}_{file.filename}"
        save_path = os.path.join(UPLOAD_FOLDER, filename)
        
        # Save the uploaded file
        with open(save_path, "wb") as buffer:
            shutil.copyfileobj(file.file, buffer)
        
        # Trigger the Kafka pipeline
        split_image(save_path, job_id)
        
        # Redirect to the status page for this job
        return RedirectResponse(url=f"/status/{job_id}", status_code=303)
        
    except Exception as e:
        print(f"Upload failed: {e}")
        return RedirectResponse(url="/", status_code=400)
    finally:
        await file.close()

@app.get("/status/{job_id}", response_class=HTMLResponse)
async def job_status(request: Request, job_id: str):
    """Serves the status page for a specific job."""
    job_data = db.hgetall(f"job:{job_id}")
    if not job_data:
        raise HTTPException(status_code=404, detail="Job not found")
        
    processed_tiles = db.hlen(f"job:{job_id}:tiles")
    status = job_data.get('status', 'unknown')
    
    # Pass data to the Jinja2 template
    context = {
        "request": request,
        "job_id": job_id,
        "status": status,
        "total_tiles": job_data.get('total_tiles', 0),
        "processed_tiles": processed_tiles,
    }
    
    # If complete, add the path to the result image
    if status == 'complete':
        # Create a URL path for the static file
        result_filename = os.path.basename(job_data.get('result_path', ''))
        context['result_url'] = f"/static/{result_filename}"

    return templates.TemplateResponse("status.html", context)


@app.get("/dashboard", response_class=HTMLResponse)
async def dashboard(request: Request):
    """
    Serves the worker monitoring dashboard.
    CRITICAL FIX: Only fetch simple STRING keys (worker status) and ignore HASH keys (:info).
    """
    # Use db.scan_iter for efficiency and to find keys matching the pattern
    worker_keys = db.keys("worker:*")
    workers = []
    
    for key in worker_keys:
        # Key is already decoded since db uses decode_responses=True
        # We must skip the worker:ID:info keys, which hold HASH maps
        if key.endswith(":info"):
            continue 
        
        # Get the simple status string from the key (e.g., 'alive')
        status = db.get(key)
        
        # Extract the worker ID from the key (e.g., Worker-A)
        worker_id = key.split(":")[-1]

        workers.append({
            "id": worker_id,
            "status": status
        })
        
    return templates.TemplateResponse("dashboard.html", {"request": request, "workers": workers})


@app.get("/results/{job_id}")
async def get_processed_image(job_id: str):
    """Serves the final processed image file directly."""
    job_data = db.hgetall(f"job:{job_id}")
    if job_data.get('status') == 'complete':
        file_path = job_data.get('result_path')
        if file_path and os.path.exists(file_path):
            return FileResponse(file_path, media_type="image/jpeg")
    
    raise HTTPException(status_code=404, detail="Result not found or not yet complete")


# --- API-Only Endpoints (for programmatic access) ---
class JobStatus(BaseModel):
    job_id: str
    status: str
    total_tiles: int
    processed_tiles: int
    result_url: str | None = None

@app.get("/api/status/{job_id}", response_model=JobStatus)
async def api_job_status(job_id: str):
    """Returns the job status as a JSON object."""
    job_data = db.hgetall(f"job:{job_id}")
    if not job_data:
        raise HTTPException(status_code=404, detail="Job not found")

    processed_tiles = db.hlen(f"job:{job_id}:tiles")
    status = job_data.get('status', 'unknown')
    result_url = None

    if status == 'complete':
        result_filename = os.path.basename(job_data.get('result_path', ''))
        result_url = app.url_path_for('static', path=result_filename)
        # We need the full URL for an API response (Assuming local access for simplicity)
        result_url = f"http://127.0.0.1:8000{result_url}" 

    return JobStatus(
        job_id=job_id,
        status=status,
        total_tiles=int(job_data.get('total_tiles', 0)),
        processed_tiles=processed_tiles,
        result_url=result_url
    )

# --- How to Run ---
if __name__ == "__main__":
    print("--- To run this app, use the command: ---")
    print("uvicorn app:app --host 0.0.0.0 --port 8000 --reload")
