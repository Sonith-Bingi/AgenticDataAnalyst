import requests
from config import Settings

class LLMClient:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.api_key = settings.gemini_api_key
        self.model_version = settings.model_version
        self.url = f"https://generativelanguage.googleapis.com/v1beta/models/{self.model_version}:generateContent"

    def chat(self, messages, max_retries=3):
        headers = {"x-goog-api-key": self.api_key, "Content-Type": "application/json"}
        payload = {"contents": messages}
        for attempt in range(max_retries):
            response = requests.post(self.url, json=payload, headers=headers)
            if response.status_code == 200:
                try:
                    return response.json()["candidates"][0]["content"]["parts"][0]["text"]
                except Exception:
                    continue
            else:
                continue
        raise RuntimeError(f"LLM API failed after {max_retries} attempts: {response.text}")
