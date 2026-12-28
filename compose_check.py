"""Run against a fresh, isolated demo Compose project only."""
import subprocess
import time
import httpx


def compose(*args):
    return subprocess.check_output(["docker", "compose", *args], text=True).strip()


def ready(client):
    for _ in range(60):
        try:
            if client.get("/health").json().get("demo") is True:
                return
        except httpx.HTTPError:
            pass
        time.sleep(1)
    raise RuntimeError("demo failed to start")


def main():
    with httpx.Client(base_url="http://127.0.0.1:8000", trust_env=False) as client:
        ready(client)
        r = client.post("/v1/chat/completions", headers={"Authorization":"Bearer demo-key"},
                        json={"model":"chat","messages":[{"role":"user","content":"probe"}]})
        r.raise_for_status()
        assert r.json()["choices"][0]["message"]["content"] == "Demo: probe"
        uid = r.headers["x-request-id"]
        assert compose("exec","-T","redis","redis-cli","--scan","--pattern","relay:bucket:*")
        compose("restart","gateway")
        ready(client)
        stats = client.get("/admin/stats", headers={"Authorization":"Bearer demo-admin"}).json()
        assert any(row["id"] == uid and row["result"] == "200" for row in stats["calls"])
        assert compose("exec","-T","postgres","psql","-U","relay","-Atc",
                       "SELECT count(*) FROM calls WHERE result='200'") != "0"
        print("Compose OK: HTTP, Redis bucket, PostgreSQL audit, gateway restart")


if __name__ == "__main__":
    main()
