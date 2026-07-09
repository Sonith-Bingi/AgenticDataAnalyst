import json
import logging
import time
import httpx
from config import Settings
from core.observability import log_event

logger = logging.getLogger(__name__)

# Neutral schema, translated into each provider's own structured-output
# mechanism below (Gemini's responseSchema vs Groq's response_format
# json_schema) so a guaranteed-shape JSON parse replaces regex-based
# extraction on both providers, not just one.
SQL_SCHEMA_PROPERTIES = {
    "sql": {"type": "string", "description": "The SQL query that answers the user's question."},
    "reasoning": {"type": "string", "description": "One or two sentences on why this query answers the question."},
}


class GeminiClient:
    """
    Calls Gemini's generateContent API. Conversation history is passed in
    the neutral {"role": "user"|"assistant", "content": "..."} shape used
    by agent/planner.py and translated to Gemini's own
    {"role": "user"|"model", "parts": [{"text": ...}]} format here.
    """

    def __init__(self, settings: Settings):
        self.settings = settings
        self.api_key = settings.gemini_api_key
        self.model = settings.model_version
        self.url = f"https://generativelanguage.googleapis.com/v1beta/models/{self.model}:generateContent"
        # One client reused for the process's lifetime (connection pooling)
        # rather than a new one per call. This class lives inside
        # DataAnalystAgent, itself created once at process startup, so its
        # lifetime already matches the process — no explicit close needed.
        self._client = httpx.AsyncClient(timeout=30)

    async def generate_sql(self, messages, max_retries=3):
        contents = [
            {"role": "model" if m["role"] == "assistant" else "user", "parts": [{"text": m["content"]}]}
            for m in messages
        ]
        headers = {"x-goog-api-key": self.api_key, "Content-Type": "application/json"}
        payload = {
            "contents": contents,
            "generationConfig": {
                "responseMimeType": "application/json",
                "responseSchema": {
                    "type": "object",
                    "properties": SQL_SCHEMA_PROPERTIES,
                    "required": ["sql"],
                },
            },
        }
        start = time.monotonic()
        last_response = None
        last_error = None
        for attempt in range(max_retries):
            try:
                last_response = await self._client.post(self.url, json=payload, headers=headers)
            except httpx.HTTPError as e:
                last_error = f"{type(e).__name__}: {e}"
                continue
            if last_response.status_code == 200:
                try:
                    body = last_response.json()
                    raw_text = body["candidates"][0]["content"]["parts"][0]["text"]
                    parsed = json.loads(raw_text)
                    if "sql" in parsed:
                        usage = body.get("usageMetadata", {})
                        log_event(
                            logger, "llm_generation",
                            provider="gemini", model=self.model, http_retry=attempt,
                            duration_ms=round((time.monotonic() - start) * 1000, 2),
                            prompt=messages, completion=raw_text,
                            input_tokens=usage.get("promptTokenCount"),
                            output_tokens=usage.get("candidatesTokenCount"),
                            total_tokens=usage.get("totalTokenCount"),
                        )
                        return parsed, raw_text
                except Exception:
                    continue
        detail = last_response.text if last_response is not None else (last_error or "no response")
        log_event(
            logger, "llm_generation_failed", level=logging.ERROR,
            provider="gemini", model=self.model,
            duration_ms=round((time.monotonic() - start) * 1000, 2), error=detail[:500],
        )
        raise RuntimeError(f"Gemini API failed after {max_retries} attempts: {detail}")


class GroqClient:
    """
    Calls Groq's OpenAI-compatible chat completions API. `messages` is
    already in the {"role": "user"|"assistant", "content": "..."} shape
    agent/planner.py builds — no translation needed, unlike GeminiClient.
    """

    def __init__(self, settings: Settings):
        self.settings = settings
        self.api_key = settings.groq_api_key
        self.model = settings.groq_model
        self.url = "https://api.groq.com/openai/v1/chat/completions"
        self._client = httpx.AsyncClient(timeout=30)

    async def generate_sql(self, messages, max_retries=3):
        headers = {"Authorization": f"Bearer {self.api_key}", "Content-Type": "application/json"}
        payload = {
            "model": self.model,
            "messages": messages,
            "response_format": {
                "type": "json_schema",
                "json_schema": {
                    "name": "sql_response",
                    # strict:true requires every property listed in
                    # `required` and additionalProperties:false — only
                    # supported on a couple of Groq models today (see
                    # config.py's groq_model comment).
                    "strict": True,
                    "schema": {
                        "type": "object",
                        "properties": SQL_SCHEMA_PROPERTIES,
                        "required": ["sql", "reasoning"],
                        "additionalProperties": False,
                    },
                },
            },
        }
        start = time.monotonic()
        last_response = None
        last_error = None
        for attempt in range(max_retries):
            try:
                last_response = await self._client.post(self.url, json=payload, headers=headers)
            except httpx.HTTPError as e:
                last_error = f"{type(e).__name__}: {e}"
                continue
            if last_response.status_code == 200:
                try:
                    body = last_response.json()
                    raw_text = body["choices"][0]["message"]["content"]
                    parsed = json.loads(raw_text)
                    if "sql" in parsed:
                        usage = body.get("usage", {})
                        log_event(
                            logger, "llm_generation",
                            provider="groq", model=self.model, http_retry=attempt,
                            duration_ms=round((time.monotonic() - start) * 1000, 2),
                            prompt=messages, completion=raw_text,
                            input_tokens=usage.get("prompt_tokens"),
                            output_tokens=usage.get("completion_tokens"),
                            total_tokens=usage.get("total_tokens"),
                        )
                        return parsed, raw_text
                except Exception:
                    continue
        detail = last_response.text if last_response is not None else (last_error or "no response")
        log_event(
            logger, "llm_generation_failed", level=logging.ERROR,
            provider="groq", model=self.model,
            duration_ms=round((time.monotonic() - start) * 1000, 2), error=detail[:500],
        )
        raise RuntimeError(f"Groq API failed after {max_retries} attempts: {detail}")


def build_llm_client(settings: Settings):
    if settings.llm_provider == "groq":
        return GroqClient(settings)
    return GeminiClient(settings)
