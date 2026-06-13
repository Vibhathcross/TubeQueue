# 🎬 TubeQueue

An intelligent, standalone YouTube video uploader and scheduling engine. TubeQueue transforms raw video files into a disciplined, automated publishing pipeline, managing OAuth 2.0 authentication, resumable chunked uploads, cadence-aware scheduling, and background queue processing.

---

## ✦ Features

*   **🎯 OAuth 2.0 Authentication:** Seamless desktop OAuth flow with automatic token refresh and persistence.
*   **📦 SQLite Queue Database:** Persistent upload queue with detailed status tracking (`pending`, `uploading`, `completed`, `failed`, `paused`), retry logic, and history logs.
*   **⏰ Cadence Scheduling:** Automatically calculates the optimal upload slots based on your configured cadence (e.g., publish every 2 days at a specific time) or queues for specific custom slots.
*   **📤 Resumable Uploads:** Chunked uploading via Google's resumable protocol (5 MB chunks), allowing uploads to recover and complete even after network drops.
*   **🧠 Background Daemon:** Background thread polls the queue database every 60 seconds, verifying scheduling times and performing automated uploads without blocking your main application.
*   **🔧 Step-by-Step Wizard:** An interactive CLI wizard that guides you through credential creation on the Google Cloud Console, API activation, downloading keys, and client authentication.
*   **📜 History Log:** Archive logs containing details of every upload attempt, video IDs, timestamps, and error traces.
*   **🎛️ Interactive CLI Menu:** Direct execution support with a built-in terminal dashboard.

---

## ✦ Architecture

```
┌───────────────────────────────────────────────────────────────┐
│                      Your Application                         │
│  ┌───────────────────────┐         ┌───────────────────────┐  │
│  │   Video Generation    │────────▶│ queue_video_for_      │  │
│  │    or Pipeline        │         │   upload()            │  │
│  └───────────────────────┘         └───────────────────────┘  │
└───────────────────────────────────────┬───────────────────────┘
                                        │ (Write to DB)
                                        ▼
┌───────────────────────────────────────────────────────────────┐
│                          TubeQueue                            │
│  ┌───────────────────────┐         ┌───────────────────────┐  │
│  │   SQLite Database     │         │   QueueProcessor      │  │
│  │ (youtube_scheduler.db)│◀────────│ (Background Thread)   │  │
│  └───────────────────────┘         └───────────────────────┘  │
└───────────────────────────────────────┬───────────────────────┘
                                        │ (OAuth + Upload)
                                        ▼
┌───────────────────────────────────────────────────────────────┐
│                     YouTube Data API v3                       │
│  ┌───────────────────────┐         ┌───────────────────────┐  │
│  │    Resumable Chunk    │────────▶│   Published Video     │  │
│  │    Media Uploads      │         │   (public/private)    │  │
│  └───────────────────────┘         └───────────────────────┘  │
└───────────────────────────────────────────────────────────────┘
```

---

## ✦ Getting Started

### 1. Installation

Install the required Google API libraries and formatting dependencies:

```bash
pip install google-api-python-client google-auth-oauthlib google-auth-httplib2 colorama
```

### 2. Setup Wizard

To initialize TubeQueue and create your developer credentials, run:

```bash
python youtube_scheduler.py
```

Choose **Option 1 (Run Interactive Setup Wizard)**. The program will print step-by-step instructions to:
1.  Go to the [Google Cloud Console](https://console.cloud.google.com/).
2.  Create a project (e.g., `TubeQueue-Scheduler`).
3.  Enable the **YouTube Data API v3** under API Library.
4.  Configure the **OAuth Consent Screen** (User Type: External, scope: `youtube.upload`, test user: your email).
5.  Create **Credentials** -> **OAuth client ID** (Application type: Desktop app).
6.  Download the client secret JSON file, rename it to `client_secrets.json`, and place it in the same directory as `youtube_scheduler.py`.
7.  Authenticate through your browser when prompted.

Once completed, TubeQueue creates:
*   `token.pickle` (Cached authentication token for auto-refresh)
*   `youtube_scheduler.db` (SQLite database)
*   `uploads/` (Default folder for staging videos)

---

## ✦ API Usage

TubeQueue can be integrated into any Python codebase:

```python
from youtube_scheduler import (
    initialize_scheduler,
    activate_youtube_mode,
    queue_video_for_upload,
    get_scheduler_status,
    get_queue_table
)

# 1. Initialize DB and create upload directories
initialize_scheduler()

# 2. Spin up the background upload daemon
activate_youtube_mode()

# 3. Queue a video for publishing
result = queue_video_for_upload(
    video_path="path/to/video.mp4",
    title="My Automated Video",
    description="This video was scheduled and uploaded automatically using TubeQueue.",
    privacy_status="private",  # public, unlisted, or private
    category_id="22"            # 22 = People & Blogs
)

print(f"Scheduled for: {result['scheduled_time']}")
print(f"Queue Status: {get_scheduler_status()}")
print(get_queue_table())
```

---

## ✦ Database Schema

TubeQueue manages three SQLite tables inside `youtube_scheduler.db`:

### 1. `upload_queue`
Main queue storing pending and processing items.
*   `id` (INTEGER, Primary Key): Unique auto-incrementing ID.
*   `video_path` (TEXT): Absolute path to local video file.
*   `title` (TEXT): Video title (max 100 characters).
*   `description` (TEXT): Video description (max 5000 characters).
*   `privacy_status` (TEXT): `public`, `unlisted`, or `private`.
*   `category_id` (TEXT): YouTube video category (default: `22`).
*   `scheduled_time` (TEXT): ISO 8601 datetime of intended upload slot.
*   `status` (TEXT): `pending`, `uploading`, `completed`, `failed`, or `paused`.
*   `upload_progress` (REAL): Progress percentage (0.0 to 100.0).
*   `video_id` (TEXT): The unique YouTube video ID (populated after success).
*   `error_message` (TEXT): Diagnostic traceback if an upload fails.
*   `retry_count` (INTEGER): Number of times the daemon attempted a re-upload.

### 2. `upload_log`
Archive records for completed/failed jobs.
*   `id` (INTEGER, Primary Key)
*   `queue_id` (INTEGER): Reference to the original queue item.
*   `video_path` (TEXT), `title` (TEXT), `status` (TEXT), `video_id` (TEXT)
*   `error_message` (TEXT)
*   `timestamp` (TEXT): ISO datetime when the upload was attempted.

### 3. `settings`
Persistent key-value configuration.
*   `cadence_days` (default `2`): Number of days between consecutive scheduled posts.
*   `default_privacy` (default `private`)
*   `default_category` (default `22`)
*   `anchored_time` (default `10:00`): Preferred time of day to publish (HH:MM).
*   `auto_process` (default `true`): Toggle the background thread execution.

---

## ✦ License

This project is licensed under the [MIT License](LICENSE) - see the LICENSE file for details.  
Developed by [Vibhath T K](https://github.com/Vibhathcross).