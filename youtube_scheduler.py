"""
youtube_scheduler.py — TubeQueue YouTube Upload & Scheduling Engine

Full OAuth 2.0 authentication, queue management, resumable uploads,
cadence control, and interactive credential setup.

If credentials are missing, the interactive setup wizard will guide you
step by step via the terminal to set them up.

Author: Vibhath T K (https://github.com/Vibhathcross)
"""

import os
import sys
import json
import pickle
import sqlite3
import threading
import time
import webbrowser
from datetime import datetime, timedelta
from colorama import Fore, Style, init

# ── Google API imports (installed separately) ──
try:
    from google_auth_oauthlib.flow import InstalledAppFlow
    from google.auth.transport.requests import Request
    from googleapiclient.discovery import build
    from googleapiclient.http import MediaFileUpload
    from googleapiclient.errors import HttpError
    GOOGLE_API_AVAILABLE = True
except ImportError:
    GOOGLE_API_AVAILABLE = False

init(autoreset=True)

# ── Constants ──
PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
CLIENT_SECRETS_FILE = os.path.join(PROJECT_DIR, 'client_secrets.json')
TOKEN_FILE = os.path.join(PROJECT_DIR, 'token.pickle')
DB_PATH = os.path.join(PROJECT_DIR, 'youtube_scheduler.db')
QUEUE_DIR = os.path.join(PROJECT_DIR, 'assets', 'yt_queue')

SCOPES = ['https://www.googleapis.com/auth/youtube.upload']

DEFAULT_CADENCE_DAYS = 2       # Default: 2 days between uploads
DEFAULT_PRIVACY = "private"     # Default: private uploads
DEFAULT_CATEGORY = "22"         # 22 = People & Blogs


# ═══════════════════════════════════════════════════════════════
# DATABASE LAYER
# ═══════════════════════════════════════════════════════════════

def _init_database():
    """Creates youtube_scheduler.db with all required tables if not exist."""
    os.makedirs(os.path.dirname(DB_PATH) if os.path.dirname(DB_PATH) else '.', exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()

    # ── Upload Queue ──
    c.execute('''
        CREATE TABLE IF NOT EXISTS upload_queue (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            video_path TEXT NOT NULL,
            title TEXT NOT NULL,
            description TEXT DEFAULT '',
            privacy_status TEXT DEFAULT 'private',
            category_id TEXT DEFAULT '22',
            scheduled_time TEXT,         -- ISO format datetime
            status TEXT DEFAULT 'pending',
            -- pending | uploading | completed | failed | paused
            upload_progress REAL DEFAULT 0.0,
            video_id TEXT,               -- YouTube video ID after upload
            error_message TEXT,
            retry_count INTEGER DEFAULT 0,
            created_at TEXT DEFAULT (datetime('now')),
            updated_at TEXT DEFAULT (datetime('now'))
        )
    ''')

    # ── Upload History Log ──
    c.execute('''
        CREATE TABLE IF NOT EXISTS upload_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            queue_id INTEGER,
            video_path TEXT,
            title TEXT,
            status TEXT,
            video_id TEXT,
            error_message TEXT,
            timestamp TEXT DEFAULT (datetime('now'))
        )
    ''')

    # ── Settings ──
    c.execute('''
        CREATE TABLE IF NOT EXISTS settings (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        )
    ''')

    # Insert default settings if not present
    defaults = {
        'cadence_days': str(DEFAULT_CADENCE_DAYS),
        'default_privacy': DEFAULT_PRIVACY,
        'default_category': DEFAULT_CATEGORY,
        'anchored_time': '10:00',       # Default upload time: 10:00 AM
        'auto_process': 'true',
        'channel_name': '',
        'total_uploads': '0'
    }
    for k, v in defaults.items():
        c.execute('INSERT OR IGNORE INTO settings (key, value) VALUES (?, ?)', (k, v))

    # Ensure the queue directory exists
    os.makedirs(QUEUE_DIR, exist_ok=True)

    conn.commit()
    conn.close()
    return True


def _get_setting(key, default=None):
    """Get a setting from the database."""
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute('SELECT value FROM settings WHERE key = ?', (key,))
    row = c.fetchone()
    conn.close()
    return row[0] if row else default


def _set_setting(key, value):
    """Set a setting in the database."""
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute('INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)', (key, str(value)))
    conn.commit()
    conn.close()


def _add_to_queue(video_path, title, description="", privacy_status=None,
                  category_id=None, scheduled_time=None):
    """Add a video to the upload queue."""
    if not privacy_status:
        privacy_status = _get_setting('default_privacy', DEFAULT_PRIVACY)
    if not category_id:
        category_id = _get_setting('default_category', DEFAULT_CATEGORY)

    # Calculate scheduled time based on cadence if not specified
    if not scheduled_time:
        scheduled_time = _calculate_next_slot()

    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute('''
        INSERT INTO upload_queue 
        (video_path, title, description, privacy_status, category_id, scheduled_time, status)
        VALUES (?, ?, ?, ?, ?, ?, 'pending')
    ''', (video_path, title, description, privacy_status, category_id, scheduled_time))
    queue_id = c.lastrowid
    conn.commit()
    conn.close()
    return queue_id


def _get_queue(status=None):
    """Get queued videos, optionally filtered by status."""
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    if status:
        c.execute('SELECT * FROM upload_queue WHERE status = ? ORDER BY scheduled_time ASC', (status,))
    else:
        c.execute('SELECT * FROM upload_queue ORDER BY scheduled_time ASC')
    rows = c.fetchall()
    conn.close()
    return rows


def _update_queue_status(queue_id, status, progress=None, video_id=None, error=None):
    """Update the status of a queued video."""
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    updates = ['status = ?', "updated_at = datetime('now')"]
    params = [status]

    if progress is not None:
        updates.append('upload_progress = ?')
        params.append(progress)
    if video_id:
        updates.append('video_id = ?')
        params.append(video_id)
    if error:
        updates.append('error_message = ?')
        params.append(error)

    params.append(queue_id)
    c.execute(f'UPDATE upload_queue SET {", ".join(updates)} WHERE id = ?', params)
    conn.commit()
    conn.close()


def _log_upload(queue_id, video_path, title, status, video_id=None, error=None):
    """Log an upload event."""
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute('''
        INSERT INTO upload_log (queue_id, video_path, title, status, video_id, error_message)
        VALUES (?, ?, ?, ?, ?, ?)
    ''', (queue_id, video_path, title, status, video_id, error))
    conn.commit()
    conn.close()


def _calculate_next_slot():
    """Calculate the next available upload slot based on cadence."""
    cadence_days = int(_get_setting('cadence_days', DEFAULT_CADENCE_DAYS))
    anchored_time = _get_setting('anchored_time', '10:00')

    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute('SELECT scheduled_time FROM upload_queue WHERE status != "failed" ORDER BY scheduled_time DESC LIMIT 1')
    last = c.fetchone()
    conn.close()

    now = datetime.now()
    if last:
        last_time = datetime.fromisoformat(last[0])
        next_time = last_time + timedelta(days=cadence_days)
    else:
        next_time = now + timedelta(hours=1)  # First video: 1 hour from now

    # Apply anchored time
    hour, minute = map(int, anchored_time.split(':'))
    next_time = next_time.replace(hour=hour, minute=minute, second=0, microsecond=0)

    # If the calculated time is in the past, push it forward
    if next_time < now:
        next_time = next_time + timedelta(days=cadence_days)

    return next_time.isoformat()


# ═══════════════════════════════════════════════════════════════
# INTERACTIVE CREDENTIAL SETUP
# ═══════════════════════════════════════════════════════════════

def interactive_credential_setup(speak_callback=None, input_callback=None):
    """
    Guides the user through YouTube API credential setup interactively.
    Uses speak_callback for voice/text output and input_callback
    for user input. Falls back to print/input if callbacks not provided.

    Returns True if setup was completed successfully.
    """
    global GOOGLE_API_AVAILABLE
    def speak(msg, mood="calm"):
        if speak_callback:
            speak_callback(msg, mood)
        else:
            print(f"\n{Fore.CYAN}[TubeQueue]: {msg}{Style.RESET_ALL}")

    def get_input(prompt):
        if input_callback:
            return input_callback(prompt)
        return input(f"\n{Fore.YELLOW}You: {Style.RESET_ALL}")

    def print_step(step_num, title):
        print(f"\n{Fore.MAGENTA}{'='*60}")
        print(f"  STEP {step_num}: {title}")
        print(f"{'='*60}{Style.RESET_ALL}")

    print(f"\n{Fore.GREEN}{Style.BRIGHT}")
    print("  ╔═══════════════════════════════════════════════════════╗")
    print("  ║       YOUTUBE SCHEDULER — CREDENTIAL SETUP           ║")
    print("  ║     Let's get you connected to YouTube API.          ║")
    print("  ╚═══════════════════════════════════════════════════════╝")
    print(f"{Style.RESET_ALL}")

    speak("I need YouTube API credentials to schedule and upload videos for you, Boss. "
          "Let me walk you through the setup. It takes about 5 minutes.", "smiling")

    get_input("Press Enter when you're ready to begin...")

    # ── STEP 1: Check prerequisites ──
    print_step(1, "Installing Required Libraries")
    speak("Step 1: I need to install the Google API libraries.", "calm")

    if not GOOGLE_API_AVAILABLE:
        print(f"\n{Fore.YELLOW}Installing required Python packages...{Style.RESET_ALL}")
        speak("Installing google-api-python-client and OAuth libraries. This may take a moment.", "calm")
        try:
            import subprocess
            subprocess.run([
                sys.executable, "-m", "pip", "install",
                "google-api-python-client",
                "google-auth-oauthlib",
                "google-auth-httplib2"
            ], check=True, capture_output=True)
            print(f"{Fore.GREEN}✓ Libraries installed successfully.{Style.RESET_ALL}")
            speak("Libraries installed successfully.", "smiling")
            # Re-import
            from google_auth_oauthlib.flow import InstalledAppFlow
            from google.auth.transport.requests import Request
            from googleapiclient.discovery import build
            from googleapiclient.http import MediaFileUpload
            from googleapiclient.errors import HttpError
            GOOGLE_API_AVAILABLE = True
        except Exception as e:
            print(f"{Fore.RED}✗ Installation failed: {e}{Style.RESET_ALL}")
            speak(f"The library installation failed. Error: {str(e)}. "
                  "Please run this command manually in your terminal: "
                  "pip install google-api-python-client google-auth-oauthlib google-auth-httplib2", "apologetic")
            return False
    else:
        print(f"{Fore.GREEN}✓ Libraries already installed.{Style.RESET_ALL}")

    get_input("Press Enter to continue to Step 2...")

    # ── STEP 2: Check for client_secrets.json ──
    print_step(2, "Setting Up Google Cloud Credentials")
    speak("Step 2: I need your YouTube API credentials from Google Cloud Console.", "calm")

    if os.path.exists(CLIENT_SECRETS_FILE):
        print(f"{Fore.GREEN}✓ client_secrets.json found!{Style.RESET_ALL}")
        # Validate it
        try:
            with open(CLIENT_SECRETS_FILE) as f:
                data = json.load(f)
            if 'installed' in data and 'client_id' in data['installed']:
                client_id_preview = data['installed']['client_id'][:20]
                print(f"{Fore.GREEN}  Client ID: {client_id_preview}...{Style.RESET_ALL}")
                speak(f"I found your client secrets file. The client ID starts with {client_id_preview}. Looks good!", "smiling")
            else:
                print(f"{Fore.YELLOW}  File exists but may be invalid. Will proceed anyway.{Style.RESET_ALL}")
        except:
            print(f"{Fore.YELLOW}  File exists but could not be parsed. Will try to use it.{Style.RESET_ALL}")
    else:
        print(f"\n{Fore.RED}╔═══════════════════════════════════════════════════════╗")
        print(f"║    client_secrets.json NOT FOUND                         ║")
        print(f"╚═══════════════════════════════════════════════════════════╝{Style.RESET_ALL}")
        print()
        speak("I don't have your YouTube credentials yet. Let me guide you.", "serious")

        print(f"\n{Fore.CYAN}Please follow these steps in your browser:{Style.RESET_ALL}")
        print()
        steps = [
            ("1", "Go to Google Cloud Console",
             "→ https://console.cloud.google.com/"),
            ("2", "Sign in with vibhathcross@gmail.com",
             "→ Click the project dropdown → 'NEW PROJECT'"),
            ("3", "Name your project",
             "→ Enter 'TubeQueue-Scheduler' → Click 'CREATE'"),
            ("4", "Enable YouTube Data API v3",
             "→ Go to 'APIs & Services' → 'Library'\n"
             "→ Search 'YouTube Data API v3' → Click 'ENABLE'"),
            ("5", "Configure OAuth Consent Screen",
             "→ Go to 'APIs & Services' → 'OAuth consent screen'\n"
             "→ Select 'External' → Click 'CREATE'\n"
             "→ App name: 'TubeQueue Scheduler'\n"
             "→ User support: vibhathcross@gmail.com\n"
             "→ Developer contact: vibhathcross@gmail.com\n"
             "→ Click 'SAVE AND CONTINUE'\n"
             "→ Click 'ADD OR REMOVE SCOPES'\n"
             "→ Search for 'youtube.upload'\n"
             "→ Check the box → Click 'UPDATE'\n"
             "→ Click 'SAVE AND CONTINUE'\n"
             "→ Click 'ADD USERS' → add vibhathcross@gmail.com\n"
             "→ Click 'SAVE AND CONTINUE' → 'BACK TO DASHBOARD'"),
            ("6", "Create OAuth 2.0 Credentials",
             "→ Go to 'APIs & Services' → 'Credentials'\n"
             "→ Click '+ CREATE CREDENTIALS' → 'OAuth client ID'\n"
             "→ Application type: 'Desktop app'\n"
             "→ Name: 'TubeQueue Desktop Client'\n"
             "→ Click 'CREATE'\n"
             "→ Click 'DOWNLOAD JSON'"),
            ("7", "Place the downloaded file",
             f"→ Move the downloaded .json file to:\n"
             f"  {CLIENT_SECRETS_FILE}\n"
             f"→ Rename it to exactly: client_secrets.json"),
        ]

        for num, title, detail in steps:
            print(f"{Fore.YELLOW}  Step {num}: {Fore.WHITE}{title}{Style.RESET_ALL}")
            for line in detail.split('\n'):
                print(f"    {line}")
            print()

        speak("I've opened the Google Cloud Console in your browser for Step 1.", "smiling")

        # Open the Google Cloud Console in browser
        webbrowser.open("https://console.cloud.google.com/")

        print(f"\n{Fore.CYAN}After completing all 7 steps above, press Enter to continue...{Style.RESET_ALL}")
        input()

        # Check if the file now exists
        if os.path.exists(CLIENT_SECRETS_FILE):
            print(f"{Fore.GREEN}✓ client_secrets.json found! Thank you, Boss.{Style.RESET_ALL}")
            speak("Perfect! I found the credentials file. Thank you, Boss!", "smiling")
        else:
            print(f"{Fore.RED}✗ File still not found at: {CLIENT_SECRETS_FILE}{Style.RESET_ALL}")
            print(f"{Fore.YELLOW}Please manually copy the file to this exact location:{Style.RESET_ALL}")
            print(f"  {Fore.CYAN}{CLIENT_SECRETS_FILE}{Style.RESET_ALL}")
            print(f"{Fore.YELLOW}Then press Enter to continue...{Style.RESET_ALL}")
            input()
            if os.path.exists(CLIENT_SECRETS_FILE):
                print(f"{Fore.GREEN}✓ Found it now!{Style.RESET_ALL}")
                speak("Got it, Boss!", "smiling")
            else:
                speak("I still can't find the file. Please place it manually and run the setup again.", "apologetic")
                return False

    get_input("Press Enter to continue to Step 3...")

    # ── STEP 3: Run OAuth Authentication ──
    print_step(3, "Authenticating with Google")
    speak("Step 3: Now I'll authenticate with your YouTube account.", "calm")
    print(f"\n{Fore.CYAN}A browser window will open. Please:{Style.RESET_ALL}")
    print(f"  1. Select your Google account (vibhathcross@gmail.com)")
    print(f"  2. Click 'Continue' to grant permission")
    print(f"  3. You'll be redirected to a localhost page — that's normal")
    print(f"  4. Close the browser tab when it says 'Authentication complete'{Style.RESET_ALL}")
    print()

    try:
        speak("Opening the browser for authentication now, Boss.", "smiling")
        get_input("Press Enter to open the browser and start authentication...")

        flow = InstalledAppFlow.from_client_secrets_file(CLIENT_SECRETS_FILE, SCOPES)
        credentials = flow.run_local_server(
            port=8080,
            prompt='consent',
            success_message='Authentication complete! You can close this tab, Boss.'
        )

        # Save token
        with open(TOKEN_FILE, 'wb') as token:
            pickle.dump(credentials, token)

        print(f"\n{Fore.GREEN}✓ Authentication successful! Token saved.{Style.RESET_ALL}")
        speak("Authentication successful! I now have access to upload videos to your YouTube channel.", "smiling")

        # Fetch channel name
        try:
            youtube = build('youtube', 'v3', credentials=credentials)
            channels = youtube.channels().list(part='snippet', mine=True).execute()
            for channel in channels.get('items', []):
                channel_name = channel['snippet']['title']
                _set_setting('channel_name', channel_name)
                print(f"{Fore.GREEN}✓ Connected to channel: {channel_name}{Style.RESET_ALL}")
                speak(f"Connected to your channel: {channel_name}. Ready to upload, Boss!", "motivated")
        except Exception as e:
            print(f"{Fore.YELLOW}  (Could not fetch channel name: {e}){Style.RESET_ALL}")
            speak("Authentication done, Boss. I'm ready.", "smiling")

    except Exception as e:
        print(f"\n{Fore.RED}✗ Authentication failed: {e}{Style.RESET_ALL}")
        print(f"\n{Fore.YELLOW}Troubleshooting tips:{Style.RESET_ALL}")
        print(f"  1. Make sure client_secrets.json is valid")
        print(f"  2. Ensure port 8080 is not in use")
        print(f"  3. Check that vibhathcross@gmail.com is added as a test user")
        print(f"  4. In Google Cloud Console → Credentials → Edit OAuth client ID")
        print(f"     → Add 'http://localhost:8080/' to Authorized redirect URIs{Style.RESET_ALL}")
        speak(f"Authentication failed, Boss. Error: {str(e)}. "
              "Please check the terminal for troubleshooting tips.", "apologetic")
        return False

    # ── Final Summary ──
    print(f"\n{Fore.GREEN}{Style.BRIGHT}")
    print("  ╔═══════════════════════════════════════════════════════╗")
    print("  ║       ✅  YOUTUBE SCHEDULER IS READY!               ║")
    print("  ╚═══════════════════════════════════════════════════════╝")
    print(f"{Style.RESET_ALL}")

    channel = _get_setting('channel_name', 'your channel')
    cadence = _get_setting('cadence_days', '2')
    print(f"  Channel:    {Fore.CYAN}{channel}{Style.RESET_ALL}")
    print(f"  Cadence:    {Fore.CYAN}Every {cadence} days{Style.RESET_ALL}")
    print(f"  Token:      {Fore.CYAN}{TOKEN_FILE}{Style.RESET_ALL}")
    print(f"  DB:         {Fore.CYAN}{DB_PATH}{Style.RESET_ALL}")
    print()

    speak(f"All set, Boss! YouTube Scheduler is configured and ready. "
          f"You can now say things like, 'Schedule a video for tomorrow' "
          f"or 'Upload this video to YouTube'. I'll handle the rest.", "motivated")

    return True


# ═══════════════════════════════════════════════════════════════
# YOUTUBE API LAYER
# ═══════════════════════════════════════════════════════════════

def get_authenticated_service(speak_callback=None):
    """
    Returns an authenticated YouTube API service object.
    If token is missing/expired, it runs the OAuth flow interactively.
    """
    credentials = None

    # Load saved token
    if os.path.exists(TOKEN_FILE):
        if speak_callback:
            speak_callback("Loading saved YouTube authentication...", "calm")
        try:
            with open(TOKEN_FILE, 'rb') as token:
                credentials = pickle.load(token)
        except Exception as e:
            print(f"{Fore.RED}[YouTube] Failed to load token: {e}{Style.RESET_ALL}")
            credentials = None

    # Refresh or re-authenticate
    if not credentials or not credentials.valid:
        if credentials and credentials.expired and credentials.refresh_token:
            if speak_callback:
                speak_callback("YouTube token expired. Refreshing automatically...", "serious")
            try:
                credentials.refresh(Request())
                print(f"{Fore.GREEN}[YouTube] Token refreshed successfully.{Style.RESET_ALL}")
            except Exception as e:
                print(f"{Fore.RED}[YouTube] Token refresh failed: {e}{Style.RESET_ALL}")
                credentials = None
        else:
            return _run_oauth_flow(speak_callback)

        # Save refreshed token
        with open(TOKEN_FILE, 'wb') as token:
            pickle.dump(credentials, token)

    return build('youtube', 'v3', credentials=credentials)


def _run_oauth_flow(speak_callback=None):
    """Run the full OAuth flow (browser-based login)."""
    def speak(msg, mood="calm"):
        if speak_callback:
            speak_callback(msg, mood)
        else:
            print(f"{Fore.CYAN}[TubeQueue]: {msg}{Style.RESET_ALL}")

    if not os.path.exists(CLIENT_SECRETS_FILE):
        speak("I need your YouTube credentials to proceed.", "serious")
        print(f"\n{Fore.RED}client_secrets.json not found at:{Style.RESET_ALL}")
        print(f"  {CLIENT_SECRETS_FILE}")
        print(f"\n{Fore.YELLOW}Please download it from Google Cloud Console:{Style.RESET_ALL}")
        print(f"  1. Go to: https://console.cloud.google.com/apis/credentials")
        print(f"  2. Create OAuth 2.0 Desktop credentials")
        print(f"  3. Download the JSON and save it to the path above")
        print(f"  4. Then run the setup again{Style.RESET_ALL}")
        return None

    if not GOOGLE_API_AVAILABLE:
        speak("The Google API libraries are not installed, Boss.", "apologetic")
        print(f"{Fore.YELLOW}Run: pip install google-api-python-client google-auth-oauthlib google-auth-httplib2{Style.RESET_ALL}")
        return None

    speak("Opening browser for YouTube authentication. Please grant permission.", "smiling")
    print(f"\n{Fore.CYAN}A browser window will open for Google authentication.{Style.RESET_ALL}")
    print(f"Port: 8080  |  Scope: youtube.upload")
    print(f"After granting permission, you can close the browser tab.\n")

    try:
        flow = InstalledAppFlow.from_client_secrets_file(CLIENT_SECRETS_FILE, SCOPES)
        credentials = flow.run_local_server(
            port=8080,
            prompt='consent',
            success_message='Authentication complete! You can close this tab.'
        )

        with open(TOKEN_FILE, 'wb') as token:
            pickle.dump(credentials, token)

        speak("Authentication successful! I can now upload to your channel.", "smiling")

        # Get channel info
        try:
            youtube = build('youtube', 'v3', credentials=credentials)
            channels = youtube.channels().list(part='snippet', mine=True).execute()
            for channel in channels.get('items', []):
                _set_setting('channel_name', channel['snippet']['title'])
                speak(f"Connected to channel: {channel['snippet']['title']}", "motivated")
        except:
            pass

        return build('youtube', 'v3', credentials=credentials)

    except Exception as e:
        speak(f"Authentication failed: {str(e)}. Check the terminal.", "apologetic")
        print(f"\n{Fore.RED}Error: {e}{Style.RESET_ALL}")
        return None


def upload_video(youtube, video_path, title, description="",
                 privacy_status="private", category_id="22",
                 progress_callback=None):
    """
    Uploads a video to YouTube with resumable upload and progress tracking.
    
    Args:
        youtube: Authenticated YouTube API service
        video_path: Path to the video file
        title: Video title
        description: Video description
        privacy_status: 'private', 'unlisted', or 'public'
        category_id: YouTube category ID (default: 22 = People & Blogs)
        progress_callback: Function called with (progress_0_to_100)
    
    Returns:
        dict with {success, video_id, url, error} or None on failure
    """
    if not os.path.exists(video_path):
        return {'success': False, 'error': f"File not found: {video_path}"}

    try:
        body = {
            'snippet': {
                'title': title[:100],
                'description': description[:5000],
                'categoryId': category_id
            },
            'status': {
                'privacyStatus': privacy_status,
                'selfDeclaredMadeForKids': False
            }
        }

        media = MediaFileUpload(video_path, chunksize=1024*1024*5, resumable=True)  # 5MB chunks

        request = youtube.videos().insert(
            part=','.join(body.keys()),
            body=body,
            media_body=media
        )

        response = None
        last_progress = -1

        while response is None:
            status, response = request.next_chunk()
            if status:
                progress = int(status.progress() * 100)
                if progress != last_progress:
                    if progress_callback:
                        progress_callback(progress)
                    last_progress = progress

        video_id = response['id']
        return {
            'success': True,
            'video_id': video_id,
            'url': f"https://youtu.be/{video_id}",
            'error': None
        }

    except HttpError as e:
        return {'success': False, 'error': f"YouTube API error: {e.reason if hasattr(e, 'reason') else str(e)}"}
    except Exception as e:
        return {'success': False, 'error': f"Upload failed: {str(e)}"}


# ═══════════════════════════════════════════════════════════════
# QUEUE PROCESSOR
# ═══════════════════════════════════════════════════════════════

class QueueProcessor:
    """
    Background thread that processes the upload queue.
    Checks every 60 seconds for videos that are due for upload.
    """

    def __init__(self, speak_callback=None):
        self.speak_callback = speak_callback
        self.running = False
        self.thread = None
        self.youtube = None

    def speak(self, msg, mood="calm"):
        if self.speak_callback:
            self.speak_callback(msg, mood)
        else:
            print(f"{Fore.CYAN}[YouTube Scheduler]: {msg}{Style.RESET_ALL}")

    def start(self):
        """Start the background queue processor thread."""
        if self.running:
            return
        self.running = True
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()
        self.speak("YouTube queue processor activated. I'll check for pending uploads every minute.", "calm")

    def stop(self):
        """Stop the background queue processor."""
        self.running = False

    def _run(self):
        """Main loop — checks queue every 60 seconds."""
        while self.running:
            try:
                self._process_due_videos()
            except Exception as e:
                print(f"{Fore.RED}[Queue Processor] Error: {e}{Style.RESET_ALL}")
            time.sleep(60)  # Check every 60 seconds

    def _process_due_videos(self):
        """Process all videos that are due for upload."""
        if _get_setting('auto_process', 'true') != 'true':
            return  # Auto-processing is disabled

        auto_process = False  # Set to True to auto-upload without asking

        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        now = datetime.now().isoformat()
        c.execute('''
            SELECT * FROM upload_queue 
            WHERE status = 'pending' AND scheduled_time <= ?
            ORDER BY scheduled_time ASC
        ''', (now,))
        due_videos = c.fetchall()
        conn.close()

        if not due_videos:
            return  # Nothing due

        for video in due_videos:
            if not self.running:
                break

            queue_id = video[0]
            video_path = video[1]
            title = video[2]
            description = video[3]
            privacy = video[4]
            category = video[5]

            self.speak(f"I have a video due for upload: {title}", "calm")

            # Check if file still exists
            if not os.path.exists(video_path):
                self.speak(f"The video file for '{title}' is no longer at {video_path}. I'll skip it.", "apologetic")
                _update_queue_status(queue_id, 'failed', error=f"File not found: {video_path}")
                _log_upload(queue_id, video_path, title, 'failed', error='File not found')
                continue

            # Authenticate if needed
            if not self.youtube:
                try:
                    self.youtube = get_authenticated_service(self.speak_callback)
                except Exception as e:
                    self.speak(f"Could not authenticate with YouTube: {e}. Will retry next cycle.", "serious")
                    continue

            if not self.youtube:
                continue

            # Upload
            self.speak(f"Uploading '{title}' now, Boss.", "motivated")

            def on_progress(pct):
                _update_queue_status(queue_id, 'uploading', progress=pct)
                if pct % 25 == 0:  # Report every 25%
                    self.speak(f"Upload progress: {pct}%", "calm")

            _update_queue_status(queue_id, 'uploading', progress=0)

            result = upload_video(
                self.youtube, video_path, title, description,
                privacy, category, progress_callback=on_progress
            )

            if result and result['success']:
                _update_queue_status(queue_id, 'completed', progress=100,
                                     video_id=result['video_id'])
                _log_upload(queue_id, video_path, title, 'completed',
                            video_id=result['video_id'])
                total = int(_get_setting('total_uploads', '0')) + 1
                _set_setting('total_uploads', str(total))
                self.speak(f"Upload complete! '{title}' is live at {result['url']}", "smiling")
            else:
                error = result['error'] if result else "Unknown error"
                _update_queue_status(queue_id, 'failed', error=error)
                _log_upload(queue_id, video_path, title, 'failed', error=error)
                self.speak(f"Upload failed for '{title}': {error}", "apologetic")


# ═══════════════════════════════════════════════════════════════
# PUBLIC API (called from system_handler.py / brain.py)
# ═══════════════════════════════════════════════════════════════

# Singleton references (wired by main.py)
_queue_processor = None


def initialize_scheduler(speak_callback=None):
    """
    Initialize the YouTube Scheduler.
    - Creates database tables
    - Runs interactive credential setup if needed
    - Starts the queue processor
    
    Returns True if initialization was successful.
    """
    global _queue_processor

    print(f"\n{Fore.CYAN}{Style.BRIGHT}[YouTube Scheduler] Initializing...{Style.RESET_ALL}")

    # 1. Initialize database
    _init_database()
    print(f"{Fore.GREEN}✓ Database initialized{Style.RESET_ALL}")

    # 2. Check credentials
    if not os.path.exists(CLIENT_SECRETS_FILE) or not os.path.exists(TOKEN_FILE):
        print(f"{Fore.YELLOW}⚠  YouTube credentials not configured.{Style.RESET_ALL}")
        if speak_callback:
            speak_callback(
                "YouTube credentials are not set up, Boss. "
                "I can guide you through the setup. Say 'yes' to begin, or 'later' to skip.",
                "serious"
            )
        # Don't auto-run setup here — let the user trigger it via voice command
    else:
        print(f"{Fore.GREEN}✓ Credentials found{Style.RESET_ALL}")

    # 3. Check Google API libraries
    if not GOOGLE_API_AVAILABLE:
        print(f"{Fore.YELLOW}⚠  Google API libraries not installed.{Style.RESET_ALL}")
        if speak_callback:
            speak_callback(
                "The YouTube libraries are not installed yet, Boss. "
                "I can install them when you ask me to set up YouTube mode.",
                "calm"
            )
    else:
        print(f"{Fore.GREEN}✓ Google API libraries available{Style.RESET_ALL}")

    # 4. Create queue processor (but don't start it until YouTube mode is activated)
    _queue_processor = QueueProcessor(speak_callback=speak_callback)

    # 5. Queue directory
    os.makedirs(QUEUE_DIR, exist_ok=True)
    print(f"{Fore.GREEN}✓ Queue directory ready: {QUEUE_DIR}{Style.RESET_ALL}")

    queue_count = len(_get_queue('pending'))
    print(f"{Fore.GREEN}✓ Pending videos in queue: {queue_count}{Style.RESET_ALL}")

    print(f"{Fore.CYAN}[YouTube Scheduler] Standby mode active.{Style.RESET_ALL}")

    return True


def activate_youtube_mode(speak_callback=None):
    """
    Fully activate YouTube mode:
    - Ensures credentials exist (runs setup if needed)
    - Starts the queue processor
    - Returns status message
    """
    global _queue_processor, GOOGLE_API_AVAILABLE

    if not speak_callback:
        # Fallback print
        def speak_callback(msg, mood="calm"):
            print(f"{Fore.CYAN}[TubeQueue]: {msg}{Style.RESET_ALL}")

    # Step 1: Check/install libraries
    if not GOOGLE_API_AVAILABLE:
        speak_callback(
            "I need to install the Google YouTube libraries first. "
            "One moment please.",
            "serious"
        )
        print(f"\n{Fore.YELLOW}Installing google-api-python-client...{Style.RESET_ALL}")
        try:
            import subprocess
            subprocess.run([
                sys.executable, "-m", "pip", "install",
                "google-api-python-client",
                "google-auth-oauthlib",
                "google-auth-httplib2"
            ], check=True, capture_output=True)
            print(f"{Fore.GREEN}✓ Installation complete.{Style.RESET_ALL}")
            from google_auth_oauthlib.flow import InstalledAppFlow
            from google.auth.transport.requests import Request
            from googleapiclient.discovery import build
            from googleapiclient.http import MediaFileUpload
            from googleapiclient.errors import HttpError
            GOOGLE_API_AVAILABLE = True
            speak_callback("Libraries installed successfully!", "smiling")
        except Exception as e:
            speak_callback(f"Installation failed: {e}. "
                          "Please run: pip install google-api-python-client google-auth-oauthlib google-auth-httplib2", "apologetic")
            return "YouTube libraries installation failed."

    # Step 2: Check/run credential setup
    if not os.path.exists(CLIENT_SECRETS_FILE):
        speak_callback(
            "YouTube credentials are missing, Boss. Let me guide you through the setup.",
            "serious"
        )
        success = interactive_credential_setup(speak_callback=speak_callback)
        if not success:
            return "YouTube credential setup was cancelled."
    elif not os.path.exists(TOKEN_FILE):
        # Has client secrets but hasn't authenticated yet
        speak_callback(
            "I have the credential file, but I haven't authenticated with YouTube yet. "
            "Let me do that now, Boss.",
            "calm"
        )
        service = _run_oauth_flow(speak_callback)
        if not service:
            return "YouTube authentication failed."
        speak_callback("Authentication successful, Boss!", "smiling")
    else:
        # Check if token is still valid by trying to load it
        try:
            youtube = get_authenticated_service(speak_callback)
            if not youtube:
                speak_callback("Token seems invalid. Re-authenticating...", "serious")
                youtube = _run_oauth_flow(speak_callback)
        except:
            speak_callback("Token seems invalid. Re-authenticating...", "serious")
            youtube = _run_oauth_flow(speak_callback)

    # Step 3: Initialize the database (just in case)
    _init_database()

    # Step 4: Start queue processor
    global _queue_processor
    if _queue_processor is None:
        _queue_processor = QueueProcessor(speak_callback=speak_callback)
    _queue_processor.start()

    # Step 5: Report status
    channel = _get_setting('channel_name', 'your channel')
    pending = len(_get_queue('pending'))

    status_msg = (
        f"YouTube Scheduler is active, Boss! "
        f"Connected to channel: {channel}. "
        f"You have {pending} video{'s' if pending != 1 else ''} in the queue. "
        f"Say 'upload this video' to queue the current project, "
        f"or 'schedule a video' to add one manually. "
        f"I'll auto-upload at the scheduled times."
    )
    speak_callback(status_msg, "motivated")

    channel_info = f"Channel: {channel}" if channel else "Not yet connected"
    return (
        f"[YouTube Scheduler] Active. Connected to {channel_info}. "
        f"Queue: {pending} pending. Auto-upload enabled."
    )


def queue_video_for_upload(video_path, title, description="",
                           privacy_status=None, schedule_for=None):
    """
    Add a video to the upload queue.
    
    Args:
        video_path: Path to the video file
        title: Video title
        description: Video description
        privacy_status: 'private', 'unlisted', 'public' (None = use default)
        schedule_for: Specific datetime string (None = auto-calculate)
    
    Returns:
        dict with {success, queue_id, scheduled_time, message}
    """
    if not os.path.exists(video_path):
        return {'success': False, 'message': f"File not found: {video_path}"}

    queue_id = _add_to_queue(video_path, title, description,
                             privacy_status=privacy_status,
                             scheduled_time=schedule_for)

    # Get the scheduled time back
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute('SELECT scheduled_time FROM upload_queue WHERE id = ?', (queue_id,))
    row = c.fetchone()
    conn.close()
    scheduled = row[0] if row else "unknown"

    # Parse scheduled time for display
    try:
        dt = datetime.fromisoformat(scheduled)
        display_time = dt.strftime("%A, %d %B %Y at %I:%M %p")
    except:
        display_time = scheduled

    return {
        'success': True,
        'queue_id': queue_id,
        'scheduled_time': scheduled,
        'message': f"Queued '{title}' for upload on {display_time}. "
                   f"I'll handle it automatically."
    }


def get_scheduler_status():
    """
    Get a full status report of the YouTube Scheduler.
    Returns a formatted string for voice/terminal output.
    """
    if not os.path.exists(DB_PATH):
        return "YouTube Scheduler database is not initialized."

    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()

    # Get counts
    counts = {}
    for status in ['pending', 'uploading', 'completed', 'failed', 'paused']:
        c.execute('SELECT COUNT(*) FROM upload_queue WHERE status = ?', (status,))
        counts[status] = c.fetchone()[0]

    # Get next scheduled
    c.execute('SELECT title, scheduled_time FROM upload_queue WHERE status = "pending" ORDER BY scheduled_time ASC LIMIT 1')
    next_up = c.fetchone()

    # Get last upload
    c.execute('SELECT title, timestamp, video_id FROM upload_log ORDER BY id DESC LIMIT 1')
    last_upload = c.fetchone()

    # Get settings
    settings = {}
    for key in ['cadence_days', 'anchored_time', 'default_privacy', 'channel_name', 'total_uploads']:
        settings[key] = _get_setting(key, 'N/A')

    conn.close()

    # Build report
    report_lines = [
        f"\n{Fore.MAGENTA}{Style.BRIGHT}✦ YOUTUBE SCHEDULER STATUS ✦{Style.RESET_ALL}",
        f"  {Fore.CYAN}Channel:{Fore.WHITE} {settings['channel_name']}{Style.RESET_ALL}",
        f"  {Fore.CYAN}Cadence:{Fore.WHITE} Every {settings['cadence_days']} days at {settings['anchored_time']}{Style.RESET_ALL}",
        f"  {Fore.CYAN}Default Privacy:{Fore.WHITE} {settings['default_privacy']}{Style.RESET_ALL}",
        f"  {Fore.CYAN}Total Uploads:{Fore.WHITE} {settings['total_uploads']}{Style.RESET_ALL}",
        f"",
        f"  {Fore.YELLOW}Queue:{Style.RESET_ALL}",
        f"    • Pending:   {counts['pending']}",
        f"    • Uploading: {counts['uploading']}",
        f"    • Completed: {counts['completed']}",
        f"    • Failed:    {counts['failed']}",
        f"    • Paused:    {counts['paused']}",
    ]

    if next_up:
        try:
            dt = datetime.fromisoformat(next_up[1])
            display = dt.strftime("%A, %d %B at %I:%M %p")
        except:
            display = next_up[1]
        report_lines.append(f"  {Fore.GREEN}Next Upload:{Fore.WHITE} '{next_up[0]}' on {display}{Style.RESET_ALL}")

    if last_upload:
        report_lines.append(f"  {Fore.GREEN}Last Upload:{Fore.WHITE} '{last_upload[0]}' ({last_upload[1]}) "
                           f"https://youtu.be/{last_upload[2]}{Style.RESET_ALL}")

    report_lines.append(f"{Fore.MAGENTA}{Style.DIM}{'═' * 50}{Style.RESET_ALL}")

    return '\n'.join(report_lines)


def set_cadence(days):
    """Set the upload cadence (days between uploads)."""
    days = max(1, min(30, int(days)))  # Clamp between 1 and 30
    _set_setting('cadence_days', str(days))
    return f"Upload cadence set to every {days} days, Boss."


def set_anchored_time(time_str):
    """Set the anchored upload time (HH:MM format)."""
    try:
        hour, minute = map(int, time_str.split(':'))
        if 0 <= hour < 24 and 0 <= minute < 60:
            _set_setting('anchored_time', time_str)
            display = datetime.now().replace(hour=hour, minute=minute).strftime("%I:%M %p")
            return f"Upload time anchored to {display}, Boss."
        else:
            return "Invalid time format. Use HH:MM (24-hour format)."
    except:
        return "Invalid time format. Use HH:MM (24-hour format)."


def set_default_privacy(level):
    """Set default privacy level for uploads."""
    level = level.lower()
    if level in ['private', 'unlisted', 'public']:
        _set_setting('default_privacy', level)
        return f"Default privacy set to {level}, Boss."
    return "Invalid privacy level. Choose: private, unlisted, or public."


def pause_auto_upload():
    """Pause automatic queue processing."""
    global _queue_processor
    if _queue_processor:
        _queue_processor.stop()
    _set_setting('auto_process', 'false')
    return "Auto-upload paused. Say 'resume uploads' to start again."


def resume_auto_upload():
    """Resume automatic queue processing."""
    global _queue_processor
    if _queue_processor:
        _queue_processor.start()
    _set_setting('auto_process', 'true')
    return "Auto-upload resumed. I'll process pending videos on schedule."


def get_queue_table():
    """Get a formatted table of the upload queue."""
    rows = _get_queue()
    if not rows:
        return "The upload queue is empty, Boss."

    lines = [f"\n{Fore.CYAN}{Style.BRIGHT}📋 YOUTUBE UPLOAD QUEUE{Style.RESET_ALL}"]
    for row in rows:
        qid, path, title, desc, priv, cat, sched, status, prog, vid, err, retry, created, updated = row
        try:
            dt = datetime.fromisoformat(sched)
            sched_display = dt.strftime("%d %b %I:%M %p")
        except:
            sched_display = sched
        status_icon = {
            'pending': f"{Fore.YELLOW}⏳",
            'uploading': f"{Fore.BLUE}📤",
            'completed': f"{Fore.GREEN}✅",
            'failed': f"{Fore.RED}❌",
            'paused': f"{Fore.WHITE}⏸"
        }.get(status, f"{Fore.WHITE}❓")
        lines.append(f"  {status_icon} {Fore.WHITE}#{qid}: {title}{Style.RESET_ALL}")
        lines.append(f"     {Fore.BLACK}Scheduled: {sched_display} | Progress: {int(prog)}%{Style.RESET_ALL}")

    return '\n'.join(lines)


# ═══════════════════════════════════════════════════════════════
# STANDALONE TEST
# ═══════════════════════════════════════════════════════════════

if __name__ == "__main__":
    print(f"\n{Fore.CYAN}YouTube Scheduler — Standalone Test{Style.RESET_ALL}")
    print(f"{'='*50}")

    # Initialize
    initialize_scheduler()

    print(f"\n{Fore.YELLOW}What would you like to do?{Style.RESET_ALL}")
    print(f"  1. Run credential setup")
    print(f"  2. Show scheduler status")
    print(f"  3. Test queue (just adds a dummy entry)")
    print(f"  4. Show queue")
    print(f"  q. Quit")
    print()

    choice = input("Choice: ").strip().lower()

    if choice == '1':
        interactive_credential_setup()
    elif choice == '2':
        print(get_scheduler_status())
    elif choice == '3':
        result = queue_video_for_upload(
            r"C:\Users\USER\Videos\test.mp4",
            "Test Video - TubeQueue Scheduler",
            "This is a test upload from TubeQueue."
        )
        print(f"\n{Fore.GREEN}{result['message']}{Style.RESET_ALL}")
    elif choice == '4':
        print(get_queue_table())
    elif choice == 'q':
        print("Goodbye!")
    else:
        print("Invalid choice.")