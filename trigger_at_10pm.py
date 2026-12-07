import time
import subprocess
from datetime import datetime

def wait_until_10pm():
    print("Waiting until 10:00 PM IST to trigger the Cloud Run job...", flush=True)
    while True:
        now = datetime.now()
        if now.hour == 22 and now.minute == 0:
            break
        remaining = (22 - now.hour) * 60 + (0 - now.minute)
        if remaining < 0:
            remaining += 24 * 60
        print(f"  Current time: {now.strftime('%I:%M %p')} — Job starts in {remaining} minutes", flush=True)
        time.sleep(60)

wait_until_10pm()

print(f"\n[{datetime.now().strftime('%I:%M %p')}] Triggering Cloud Run job now!", flush=True)
result = subprocess.run([
    "gcloud", "run", "jobs", "execute", "freshdesk-missing-data-job",
    "--region", "asia-south1",
    "--project", "frido-429506"
], capture_output=True, text=True)

print(result.stdout)
print(result.stderr)
print("\nJob triggered on GCP! You can now close your laptop.", flush=True)
print("Check progress at: https://console.cloud.google.com/run/jobs?project=frido-429506", flush=True)
