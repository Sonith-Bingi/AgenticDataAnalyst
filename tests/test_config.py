from config import Settings


def test_gemini_api_key_strips_trailing_whitespace(monkeypatch):
    monkeypatch.setenv("GEMINI_API_KEY", "some-key-with-trailing-newline\n")
    assert Settings().gemini_api_key == "some-key-with-trailing-newline"


def test_groq_api_key_strips_trailing_whitespace(monkeypatch):
    monkeypatch.setenv("GROQ_API_KEY", "  some-key-with-leading-and-trailing-space  ")
    assert Settings().groq_api_key == "some-key-with-leading-and-trailing-space"
