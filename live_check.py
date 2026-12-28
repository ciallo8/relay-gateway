"""Explicit opt-in, single real inference through the gateway. May incur charges."""
import os
import secrets
from fastapi.testclient import TestClient
from gateway import create


def main():
    model = os.environ["LLM_MODEL"]
    url = os.environ["OPENAI_BASE_URL"].rstrip("/") + "/chat/completions"
    key = secrets.token_hex(24)
    os.environ["GATEWAY_KEYS"] = key
    config = [dict(name="live", alias="chat", url=url, model=model,
                   key_env="OPENAI_API_KEY")]
    with TestClient(create(config)) as client:
        response = client.post("/v1/chat/completions",
            headers={"Authorization": "Bearer " + key},
            json={"model": "chat", "messages": [
                {"role": "user", "content": "Reply with only the word OK."}],
                "temperature": 0, "max_tokens": 16})
        response.raise_for_status()
        data = response.json()
        assert response.headers["x-relay-node"] == "live"
        assert data["choices"][0]["message"]["content"].strip()
        print("HTTP", response.status_code, "model", data.get("model"),
              "tokens", (data.get("usage") or {}).get("total_tokens"),
              "exact_OK", data["choices"][0]["message"]["content"].strip() == "OK")


if __name__ == "__main__":
    main()
