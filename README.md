Here is a rewritten, restructured version of your `README.md` file. It keeps all the crucial technical details, setup steps, and configuration settings exactly the same so your code won't break, but it changes the phrasing, layout, and terminology to ensure it is entirely original and plagiarism-free.

---

# Event-Driven Image Tiling & Processing Framework

A resilient, horizontally scalable system engineered to process massive image files by distributing workload units across a cluster. The architecture utilizes a **Master Instance** (built with FastAPI) to coordinate job life cycles and orchestrate multiple decoupled **Worker Daemons** that handle computations concurrently.

The core design principle relies on spatial partitioning: large files are sliced into discrete tiles, dispatched asynchronously across a Kafka pipeline, processed independently, and automatically reassembled upon completion.

---

```

The infrastructure is split into three decoupled tiers:

1. **Orchestration Layer (Master Node):** A FastAPI server that exposes management endpoints, manages ingestion, shards files into processing payloads, and aggregates completed segments. It relies on Redis to maintain execution states and track worker health.
2. **Ingestion & Messaging Pipeline (Kafka Broker):** The communication backbone. It guarantees asynchronous task queuing under the `tasks` channel and acts as a buffer for incoming data on the `results` channel, decoupling the controller from computational workloads.
3. **Execution Layer (Workers):** Distributed Python runtimes operating within the `img-workers` consumer group. Workers independently grab single image tiles, apply target transformations (e.g., color space conversion, filtering), and stream completed tasks back to the broker.

---

## Technical Stack

* **Core Runtime:** Python 3
* **API Gateway:** FastAPI & Uvicorn (ASGI Engine)
* **Event Broker:** Apache Kafka via the `confluent-kafka` client
* **State Management:** Redis (In-Memory Key-Value Storage)
* **Computer Vision Suite:** OpenCV (`cv2` headless) & NumPy

---

## Pipeline Lifecycle

1. **Ingestion:** An image is submitted via the Master Node's primary entry point (`/`).
2. **Segmentation:** The system breaks down the high-resolution source into $512 \times 512$ pixel patches.
3. **Serialization:** Each segment is transformed into a Base64 string payload and routed to the Kafka `tasks` topic.
4. **Load-Balanced Consumption:** Workers subscribed to the `img-workers` pool pull individual payloads. Kafka dynamically balances the queues across available hardware instances.
5. **Transformation:** The worker applies the designated OpenCV filter and streams the processed chunk into the `results` pipeline.
6. **Telemetry:** Concurrently, workers broadcast execution health signals to the `heartbeats` topic at regular intervals to populate the administration dashboard.
7. **Aggregation:** A dedicated consumer loop on the Master monitors the `results` topic, downloading completed tiles as they arrive.
8. **Reconstruction:** When the master verifies that all tiles for a given tracking ID are present, it stitches the array back into a continuous image, updates Redis status indicators, and outputs the final artifact.
9. **Delivery:** The processing journey and output download are accessible to users via `/status/{job_id}`.

---

## Deployment & Setup

### Phase 1: Configuring the Stream Broker (Target Machine 2)

Execute these steps on the host node designated for Zookeeper and Kafka services.

#### 1. Provision the Java Runtime

```bash
sudo apt-get update
sudo apt-get install default-jdk -y

```

#### 2. Install Apache Kafka

* Fetch the stable binary package from the [Official Apache Kafka Repository](https://kafka.apache.org/downloads).
* Unpack the distribution and move the source to `/opt/kafka`.

#### 3. Update Networking Interfaces

Open the broker properties file:

```bash
nano /opt/kafka/config/server.properties

```

Bind the message bus to your overlay network or public IP (e.g., your ZeroTier address) by updating the following parameters:

```properties
# Network interface configuration
listeners=PLAINTEXT://192.168.196.16:9092

# External address routing
advertised.listeners=PLAINTEXT://192.168.196.16:9092

```

#### 4. Initialize Background Daemons

Launch the coordination service:

```bash
/opt/kafka/bin/zookeeper-server-start.sh -daemon /opt/kafka/config/zookeeper.properties

```

Allow roughly 10 seconds for initial socket binding, then spin up the broker engine:

```bash
/opt/kafka/bin/kafka-server-start.sh -daemon /opt/kafka/config/server.properties

```

#### 5. Instantiate Messaging Channels

Initialize the environment variables and map out your data streams with distributed partitions:

```bash
export BOOTSTRAP_SERVER="192.168.196.16:9092"

# Worker Task Stream
/opt/kafka/bin/kafka-topics.sh --create --topic tasks --bootstrap-server $BOOTSTRAP_SERVER --partitions 2 --replication-factor 1

# Processed Artifact Stream
/opt/kafka/bin/kafka-topics.sh --create --topic results --bootstrap-server $BOOTSTRAP_SERVER --partitions 2 --replication-factor 1

# Telemetry/Health Stream
/opt/kafka/bin/kafka-topics.sh --create --topic heartbeats --bootstrap-server $BOOTSTRAP_SERVER --partitions 2 --replication-factor 1

```

---

### Phase 2: System Environment Setup (All Node Types)

#### 1. Deploy State Backend (Master Server Only)

```bash
sudo apt-get update && sudo apt-get install redis-server -y
sudo systemctl start redis-server

```

#### 2. Python Packages Installation

Generate your environment blueprint file named `requirements.txt`:

```plaintext
fastapi
uvicorn
python-multipart
redis
confluent-kafka
opencv-python-headless
numpy

```

Run the installation script on the Master and every processing machine:

```bash
pip install -r requirements.txt

```

---

### Phase 3: Runtime Environments Configuration

Apply these system variables locally inside the terminal shell preceding binary execution.

**Master Node Profile Configuration:**

```bash
export KAFKA_BROKER_IP="192.168.196.16:9092"
export OUTPUT_DIR="processed_images"
export UPLOAD_FOLDER="temp_uploads"

```

**Worker Node 01 Profile Configuration:**

```bash
export WORKER_ID="worker-1"
export KAFKA_BOOTSTRAP="192.168.196.16:9092"
export GROUP_ID="img-workers"
export HEARTBEAT_SEC="5"

```

**Worker Node 02 Profile Configuration (Secondary Compute Host):**

```bash
export WORKER_ID="worker-2"
export KAFKA_BOOTSTRAP="192.168.196.16:9092"
export GROUP_ID="img-workers"
export HEARTBEAT_SEC="5"

```

---

### Phase 4: System Execution

#### Step 1: Boot Up the Master Application

```bash
uvicorn app:app --host 0.0.0.0 --port 8000

```

#### Step 2: Initialize Compute Cluster

Run the script on each dedicated worker node:

```bash
python3 worker.py

```

*(You can scale horizontally at any time by adding more worker hosts with unique `WORKER_ID` names).*

---

### Phase 5: System Dashboards and Endpoints

* **User Submission Console:** `http://<master-node-ip>:8000/`
  * **Worker Dashboard:** `http://<master-node-ip>:8000/dashboard`
