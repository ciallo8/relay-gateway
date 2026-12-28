import json
import time
import uuid
import httpx

NODES = [dict(name=name, alias="chat", url=f"https://{name}.invalid/v1/chat/completions",
              model="echo", key_env="DEMO", weight=weight, input_price=1, output_price=2)
         for name, weight in [("east", 2), ("west", 1)]]


def echo(request):
    body = json.loads(request.content)
    content = "Demo: " + str(body["messages"][-1].get("content", ""))
    base = dict(id="chatcmpl-" + uuid.uuid4().hex, created=int(time.time()), model="echo")
    usage = dict(prompt_tokens=5, completion_tokens=3, total_tokens=8)
    message = dict(role="assistant", content=content)
    if body.get("stream"):
        def event(choices, **extra):
            data = dict(**base, object="chat.completion.chunk", choices=choices, **extra)
            return "data: " + json.dumps(data) + "\n\n"
        s = event([dict(index=0, delta=message, finish_reason=None)])
        s += event([dict(index=0, delta={}, finish_reason="stop")])
        if (body.get("stream_options") or {}).get("include_usage"):
            s += event([], usage=usage)
        return httpx.Response(200, text=s + "data: [DONE]\n\n",
                              headers={"content-type": "text/event-stream"})
    return httpx.Response(200, json=dict(**base, object="chat.completion", usage=usage,
        choices=[dict(index=0, message=message, finish_reason="stop")]))
