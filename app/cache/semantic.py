import hashlib
import json
import logging
from typing import Optional, Any, Dict
from redis.asyncio import Redis

logger = logging.getLogger(__name__)

class SemanticCache:
    def __init__(self, redis_client: Optional[Redis] = None, ttl_seconds: int = 86400):
        """
        Initializes the SemanticCache with a Redis client.
        If redis_client is None, caching operations will fail open (bypass).
        """
        self.redis = redis_client
        self.ttl = ttl_seconds

    def _generate_hash(self, body: Dict[str, Any]) -> str:
        """
        Generates a SHA-256 hash of the normalized prompt body.
        Extracts model and messages to ensure minor parameter variations (like temperature)
        don't invalidate the cache unnecessarily.
        """
        try:
            messages = body.get("messages", [])
            model = body.get("model", "")
            
            # Normalize messages by stripping whitespace and standardizing keys
            normalized_messages = []
            for msg in messages:
                normalized_messages.append({
                    "role": str(msg.get("role", "")).strip().lower(),
                    "content": str(msg.get("content", "")).strip()
                })
            
            normalized_payload = {
                "model": model.strip().lower(),
                "messages": normalized_messages
            }
            
            serialized = json.dumps(normalized_payload, sort_keys=True)
            return hashlib.sha256(serialized.encode("utf-8")).hexdigest()
        except Exception as e:
            logger.warning(f"Error normalizing body for semantic hash: {e}. Falling back to raw hash.")
            try:
                serialized = json.dumps(body, sort_keys=True)
                return hashlib.sha256(serialized.encode("utf-8")).hexdigest()
            except Exception as inner_e:
                logger.error(f"Failed to generate hash completely: {inner_e}")
                return ""

    async def get(self, body: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """
        Retrieves cached response from Redis based on the request prompt body hash.
        Fails open (returns None) if Redis is unavailable or client is not initialized.
        """
        if not self.redis:
            return None

        cache_key = self._generate_hash(body)
        if not cache_key:
            return None
            
        redis_key = f"cache:semantic:{cache_key}"
        try:
            cached_val = await self.redis.get(redis_key)
            if cached_val:
                logger.info(f"Semantic Cache Hit: {redis_key}")
                # Convert bytes to string if returned as bytes
                if isinstance(cached_val, bytes):
                    cached_val = cached_val.decode("utf-8")
                return json.loads(cached_val)
        except Exception as e:
            # Graceful fallback: log and fail open (bypass cache)
            logger.error(f"Semantic cache retrieval failed: {e}")
            
        return None

    async def set(self, body: Dict[str, Any], response: Dict[str, Any]) -> None:
        """
        Saves the response into Redis mapped by the request body hash.
        Fails open if Redis is unavailable or client is not initialized.
        """
        if not self.redis:
            return

        cache_key = self._generate_hash(body)
        if not cache_key:
            return
            
        redis_key = f"cache:semantic:{cache_key}"
        try:
            serialized_response = json.dumps(response)
            await self.redis.setex(redis_key, self.ttl, serialized_response)
            logger.info(f"Semantic Cache Store: {redis_key}")
        except Exception as e:
            # Graceful fallback: log and proceed
            logger.error(f"Semantic cache storage failed: {e}")
            
    async def clear(self) -> None:
        """
        Clears all semantic cache keys. Useful for testing and invalidation.
        """
        if not self.redis:
            return
        try:
            # Scan for cache keys and delete them
            cursor = 0
            while True:
                cursor, keys = await self.redis.scan(cursor, match="cache:semantic:*")
                if keys:
                    await self.redis.delete(*keys)
                if cursor == 0:
                    break
            logger.info("Semantic cache cleared successfully.")
        except Exception as e:
            logger.error(f"Failed to clear semantic cache: {e}")
