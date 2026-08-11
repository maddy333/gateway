import asyncio
import os
import time
from fastapi import FastAPI, HTTPException, Request, Response
from pydantic import BaseModel
from typing import List, Dict, Any

app = FastAPI(title=os.getenv("SERVICE_NAME", "mock-vllm"))

class Message(BaseModel):
    role: str
    content: str

class ChatCompletionRequest(BaseModel):
    model: str
    messages: List[Message]
    temperature: float = 1.0
    stream: bool = False

@app.post("/v1/chat/completions")
async def chat_completions(request: ChatCompletionRequest, http_request: Request):
    service_name = os.getenv("SERVICE_NAME", "mock-vllm")
    
    # Extract the last message's content to check for test hooks
    last_message_content = ""
    if request.messages:
        last_message_content = request.messages[-1].content.strip()

    # Hook for testing delay / latency spike
    if "trigger_delay" in last_message_content:
        # Simulate a slow upstream response to trigger the circuit breaker (timeout > 2s)
        await asyncio.sleep(3.0)
    
    # Hook for testing rate-limiting (upstream 429)
    if "trigger_429" in last_message_content:
        raise HTTPException(status_code=429, detail="Upstream rate limit exceeded")
    
    # Hook for testing server error (upstream 500)
    if "trigger_500" in last_message_content:
        raise HTTPException(status_code=500, detail="Internal server error in mock upstream")

    # Success case: build standard OpenAI response format
    content_response = f"This is a response from {service_name}. Received prompt: '{last_message_content}'"
    
    response_data = {
        "id": f"chatcmpl-{int(time.time())}",
        "object": "chat.completion",
        "created": int(time.time()),
        "model": request.model,
        "choices": [
            {
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": content_response
                },
                "finish_reason": "stop"
            }
        ],
        "usage": {
            "prompt_tokens": len(last_message_content.split()),
            "completion_tokens": len(content_response.split()),
            "total_tokens": len(last_message_content.split()) + len(content_response.split())
        }
    }
    
    return response_data

@app.get("/health")
async def health():
    return {"status": "ok", "service": os.getenv("SERVICE_NAME", "mock-vllm")}
