import cv2
import numpy as np
import base64
import json
import uuid
import time
from confluent_kafka import Producer, Consumer, KafkaException
import threading
import redis
import os

# --- Configuration ---
# Use the ZeroTier IP of your Kafka Broker (Node 2)
KAFKA_BROKER_IP = "192.168.196.16:9092" 
TASKS_TOPIC = "tasks"
RESULTS_TOPIC = "results"
HEARTBEATS_TOPIC = "heartbeats"

# Connect to a local Redis server
db = redis.Redis(decode_responses=True) 

# Directory to save processed images
OUTPUT_DIR = "processed_images"
if not os.path.exists(OUTPUT_DIR):
    os.makedirs(OUTPUT_DIR)

# --- Kafka Producer Setup (SIMPLE: Sticky Partitioning without Idempotence) ---
producer_config = {
    'bootstrap.servers': KAFKA_BROKER_IP,
    
    # Sticky Partitioner Optimization
    'linger.ms': 10,           # Small delay to batch messages to same partition
    'batch.size': 16384,       # 16KB batch size
    
    # Reliability (Simple mode - no idempotence)
    'acks': '1',               # Wait for leader acknowledgment
    
    # Performance
    'compression.type': 'snappy',  # Efficient compression
    
    # Timeouts
    'message.timeout.ms': 60000,
    'request.timeout.ms': 45000,
    'retries': 1000000,
    'retry.backoff.ms': 1000,
}
producer = Producer(producer_config)

# --- Image Splitting (STICKY PARTITIONING MODE) ---
def split_image(image_path, job_id, tile_size=512):
    """
    Splits an image into tiles and sends them to the 'tasks' topic.
    
    STICKY PARTITIONING:
    - No key is specified in producer.produce()
    - Kafka automatically batches tiles to the same partition
    - When batch fills or linger.ms expires, switches to next partition
    - Result: Natural load balancing across workers (50/50 split)
    """
    print(f"[{job_id}] Splitting image: {image_path}")
    img = cv2.imread(image_path)
    if img is None:
        print(f"[{job_id}] Error: Could not read image.")
        # Update Redis with error status
        db.hset(f"job:{job_id}", "status", "error_reading_image")
        return 0

    h, w, _ = img.shape
    
    # Store job metadata in Redis
    db.hset(f"job:{job_id}", "status", "processing")
    db.hset(f"job:{job_id}", "original_height", h)
    db.hset(f"job:{job_id}", "original_width", w)
    
    total_tiles = 0
    tile_coords = []

    print(f"[{job_id}] Image dimensions: {w}x{h}")

    for y in range(0, h, tile_size):
        for x in range(0, w, tile_size):
            # Calculate coordinates for the tile
            y1, y2 = y, min(y + tile_size, h)
            x1, x2 = x, min(x + tile_size, w)
            
            tile = img[y1:y2, x1:x2]
            
            # 1. Serialize: Encode tile to JPEG bytes
            _, buffer = cv2.imencode('.jpg', tile)
            
            # 2. Serialize: Encode bytes to base64 string
            img_base64 = base64.b64encode(buffer).decode('utf-8')
            
            tile_id = f"tile_{y}_{x}"
            tile_coords.append(tile_id)
            
            # 3. Create JSON message
            message = {
                "job_id": job_id,
                "tile_id": tile_id,
                "position": (y, x), # (y, x) is the top-left corner
                "image_bytes": img_base64
            }
            
            # 4. Produce message to Kafka
            # CRITICAL: No key parameter → Sticky Partitioner
            # Kafka will batch tiles to partition 0, then partition 1, alternating
            producer.produce(
                TASKS_TOPIC,
                value=json.dumps(message),
                # NO KEY → Enables Sticky Partitioning
                # Kafka automatically distributes across partitions
                callback=delivery_report
            )
            total_tiles += 1
            
            # Poll occasionally to handle callbacks and prevent buffer overflow
            if total_tiles % 10 == 0:
                producer.poll(0)

    # Flush all remaining messages
    producer.flush()
    
    # Store the list of tiles we are expecting
    db.hset(f"job:{job_id}", "total_tiles", total_tiles)
    db.hset(f"job:{job_id}", "expected_tiles", json.dumps(tile_coords))
    
    print(f"[{job_id}] ✅ Submitted {total_tiles} tiles to '{TASKS_TOPIC}' topic using Sticky Partitioner.")
    print(f"[{job_id}] 📊 Tiles will be naturally distributed across 2 partitions (workers).")
    return total_tiles

def delivery_report(err, msg):
    """ Called once for each message produced to indicate delivery result. """
    if err is not None:
        print(f"❌ Message delivery failed: {err}")
    # Uncomment below to see which partition each tile went to:
    # else:
    #     print(f"✅ Message delivered to partition {msg.partition()}")

# --- Result & Heartbeat Consumers ---

def results_consumer_thread():
    """
    Runs in a separate thread to consume processed tiles from the 'results' topic.
    """
    consumer_config = {
        'bootstrap.servers': KAFKA_BROKER_IP,
        'group.id': 'master-results-group',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': True,
        'auto.commit.interval.ms': 5000,
        'session.timeout.ms': 45000,
        'max.poll.interval.ms': 600000,
        'heartbeat.interval.ms': 3000,
        'request.timeout.ms': 45000,
    }
    consumer = Consumer(consumer_config)
    consumer.subscribe([RESULTS_TOPIC])
    print("✅ Starting Results Consumer Thread...")

    while True:
        msg = consumer.poll(1.0) # Poll for messages
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaException._PARTITION_EOF:
                continue
            else:
                print(f"❌ Consumer error: {msg.error()}")
                break
        
        # We got a message!
        try:
            data = json.loads(msg.value().decode('utf-8'))
            job_id = data['job_id']
            tile_id = data['tile_id']
            
            # Master expects 'processed_image_bytes' from the Worker
            img_base64 = data['processed_image_bytes'] 
            
            # Optional: Track which worker processed this tile
            worker_id = data.get('worker_id', 'unknown')
            
            print(f"[{job_id}] ✅ Received processed tile: {tile_id} from {worker_id}")
            
            # Store the processed tile data in Redis
            db.hset(f"job:{job_id}:tiles", tile_id, img_base64)
            
            # Update progress
            update_job_progress(job_id)
            
            # Check if this job is now complete
            check_job_completion(job_id)
        except Exception as e:
            print(f"❌ Error processing result message: {e}") 

    consumer.close()

def update_job_progress(job_id):
    """Track and display job progress"""
    job_key = f"job:{job_id}"
    job_data = db.hgetall(job_key)
    
    if not job_data:
        return
    
    total_tiles = int(job_data.get("total_tiles", 0))
    processed_tiles = db.hlen(f"job:{job_id}:tiles")
    
    if total_tiles > 0:
        progress = (processed_tiles / total_tiles) * 100
        # Print progress at milestones (every 10%)
        if processed_tiles % max(1, total_tiles // 10) == 0:
            print(f"[{job_id}] 📊 Progress: {processed_tiles}/{total_tiles} tiles ({progress:.1f}%)")

def check_job_completion(job_id):
    """
    Checks if all expected tiles for a job have been received.
    If yes, triggers reconstruction.
    """
    job_key = f"job:{job_id}"
    job_data = db.hgetall(job_key)
    
    if not job_data or job_data.get("status") not in ["processing", "reconstructing"]:
        return

    total_tiles = int(job_data.get("total_tiles", 0))
    if total_tiles == 0:
        return 
    
    # Get all the processed tiles we have stored
    processed_tiles_count = db.hlen(f"job:{job_id}:tiles")
    
    if processed_tiles_count == total_tiles:
        print(f"[{job_id}] 🎉 All {total_tiles} tiles received! Reconstructing image...")
        db.hset(job_key, "status", "reconstructing")
        reconstruct_image(job_id, job_data)

def reconstruct_image(job_id, job_data):
    """
    Re-assembles the final image from all its processed tiles.
    """
    try:
        print(f"[{job_id}] 🔨 Reconstructing image...")
        
        # Create a blank canvas of the original image size
        h = int(job_data['original_height'])
        w = int(job_data['original_width'])
        final_image = np.zeros((h, w, 3), dtype=np.uint8) # Assuming 3-channel (color) output
        
        # Get all tile data
        tile_data = db.hgetall(f"job:{job_id}:tiles")

        for tile_id, img_base64 in tile_data.items():
            # Parse position from tile_id (e.g., "tile_0_512")
            _, y, x = tile_id.split('_')
            y, x = int(y), int(x)
            
            # Get the tile's image data
            img_bytes = base64.b64decode(img_base64)
            img_array = np.frombuffer(img_bytes, dtype=np.uint8)
            processed_tile = cv2.imdecode(img_array, cv2.IMREAD_COLOR)
            
            if processed_tile is None:
                raise ValueError(f"Could not decode tile {tile_id}")

            # Paste the tile onto the canvas
            th, tw, _ = processed_tile.shape
            final_image[y:y+th, x:x+tw] = processed_tile

        # Save the final image
        output_filename = os.path.join(OUTPUT_DIR, f"{job_id}_processed.jpg")
        cv2.imwrite(output_filename, final_image)
        
        db.hset(f"job:{job_id}", "status", "complete")
        db.hset(f"job:{job_id}", "result_path", output_filename)
        print(f"[{job_id}] ✅ Reconstruction complete! Saved to {output_filename}")
        
        # Clean up tile data from Redis to save space
        db.delete(f"job:{job_id}:tiles")
        db.hdel(f"job:{job_id}", "expected_tiles")

    except Exception as e:
        print(f"[{job_id}] ❌ Error during reconstruction: {e}")
        import traceback
        traceback.print_exc()
        db.hset(f"job:{job_id}", "status", "error_reconstruction")


def heartbeats_consumer_thread():
    """
    Runs in a separate thread to consume heartbeats from workers.
    """
    consumer_config = {
        'bootstrap.servers': KAFKA_BROKER_IP,
        'group.id': 'master-heartbeat-group',
        'auto.offset.reset': 'latest', # We only care about recent heartbeats
        'session.timeout.ms': 45000,
        'max.poll.interval.ms': 600000,
        'heartbeat.interval.ms': 3000,
        'request.timeout.ms': 45000,
    }
    consumer = Consumer(consumer_config)
    consumer.subscribe([HEARTBEATS_TOPIC])
    print("✅ Starting Heartbeats Consumer Thread...")

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"❌ Heartbeat consumer error: {msg.error()}")
            break
        
        try:
            data = json.loads(msg.value().decode('utf-8'))
            worker_id = data['worker_id']
            status = data.get('status', 'alive')
            
            # Store worker status in Redis with an expiration time (e.g., 30s)
            db.set(f"worker:{worker_id}", status, ex=30)
            
        except Exception as e:
            print(f"❌ Error processing heartbeat: {e}")

    consumer.close()


def start_consumer_threads():
    """Starts all background consumer threads."""
    print("\n" + "="*60)
    print("🚀 MASTER NODE STARTING")
    print("="*60)
    print(f"📍 Kafka Broker: {KAFKA_BROKER_IP}")
    print(f"📂 Output Directory: {OUTPUT_DIR}")
    print(f"📊 Load Balancing: Sticky Partitioning (Natural 50/50 split)")
    print("="*60 + "\n")
    
    print("Starting Master Node background services...")
    threading.Thread(target=results_consumer_thread, daemon=True).start()
    threading.Thread(target=heartbeats_consumer_thread, daemon=True).start()
    print("✅ Consumer threads started.\n")


# --- Helper Functions ---

def get_active_workers():
    """Get list of currently active workers"""
    workers = []
    for key in db.scan_iter("worker:*"):
        worker_id = key.split(":")[1]
        status = db.get(key)
        if status:
            workers.append({
                "worker_id": worker_id,
                "status": status
            })
    return workers


def get_job_status(job_id):
    """Get detailed status of a job"""
    job_data = db.hgetall(f"job:{job_id}")
    if not job_data:
        return None
    
    processed_tiles = db.hlen(f"job:{job_id}:tiles")
    total_tiles = int(job_data.get("total_tiles", 0))
    
    progress = 0
    if total_tiles > 0:
        progress = (processed_tiles / total_tiles) * 100
    
    return {
        "job_id": job_id,
        "status": job_data.get("status"),
        "total_tiles": total_tiles,
        "processed_tiles": processed_tiles,
        "progress": f"{progress:.1f}%",
        "result_path": job_data.get("result_path"),
        "original_width": job_data.get("original_width"),
        "original_height": job_data.get("original_height")
    }


# --- Main Entry Point for Testing ---
if __name__ == "__main__":
    start_consumer_threads()
    
    print("Master node is ready. Waiting for image processing requests...")
    print("Press Ctrl+C to exit\n")
    
    try:
        while True:
            time.sleep(10)
            active_workers = get_active_workers()
            if active_workers:
                print(f"💓 Active workers: {[w['worker_id'] for w in active_workers]}")
            
    except KeyboardInterrupt:
        print("\n🛑 Shutting down master node...")
        producer.flush()
        print("✅ Cleanup complete. Goodbye!")
