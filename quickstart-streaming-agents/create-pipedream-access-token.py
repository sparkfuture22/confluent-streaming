import json
import os
import urllib.request

payload = json.dumps({
    "grant_type": "client_credentials",
    "client_id": os.environ["PIPEDREAM_CLIENT_ID"],
    "client_secret": os.environ["PIPEDREAM_CLIENT_SECRET"],
}).encode()

req = urllib.request.Request(
    "https://api.pipedream.com/v1/oauth/token",
    data=payload,
    method="POST",
    headers={"Content-Type": "application/json"},
)

with urllib.request.urlopen(req) as response:
    print(response.read().decode())
