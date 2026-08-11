import logging
from datetime import date
from typing import Optional, Tuple, Dict
from redis.asyncio import Redis
from app.config import settings, TierConfig

logger = logging.getLogger(__name__)

# Atomic Token-Bucket Lua Script
# KEYS[1]: rate limit token-bucket key
# ARGV[1]: bucket capacity (max tokens)
# ARGV[2]: refill rate (tokens per second)
# ARGV[3]: requested tokens to consume (typically 1)
TOKEN_BUCKET_LUA = """
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local requested = tonumber(ARGV[3]) or 1

-- Get Redis server time
local time_val = redis.call('TIME')
local now = tonumber(time_val[1]) + (tonumber(time_val[2]) / 1000000.0)

-- Get current bucket state
local data = redis.call('HMGET', key, 'tokens', 'last_update')
local tokens = tonumber(data[1])
local last_update = tonumber(data[2])

if not tokens then
    -- Initialize bucket
    tokens = capacity
    last_update = now
else
    -- Calculate refilled tokens since last update
    local elapsed = now - last_update
    if elapsed > 0 then
        local refilled = elapsed * refill_rate
        tokens = math.min(capacity, tokens + refilled)
        last_update = now
    end
end

-- Check if we have enough tokens
local allowed = false
if tokens >= requested then
    tokens = tokens - requested
    allowed = true
end

-- Save updated state
redis.call('HMSET', key, 'tokens', tokens, 'last_update', last_update)
-- Set TTL on the key to clean up idle buckets (time to fully refill + buffer)
local ttl = math.ceil(capacity / refill_rate)
redis.call('EXPIRE', key, math.max(ttl, 300))

return {allowed and 1 or 0, math.floor(tokens)}
"""

class RateLimiter:
    def __init__(self, redis_client: Optional[Redis] = None):
        self.redis = redis_client
        self.lua_script = None

    async def initialize(self) -> None:
        """Loads and registers the Lua script on the Redis server."""
        if not self.redis:
            return
        try:
            # Register the script and get a script object
            self.lua_script = self.redis.register_script(TOKEN_BUCKET_LUA)
            logger.info("Token-Bucket Lua script registered with Redis.")
        except Exception as e:
            logger.error(f"Failed to register Lua script: {e}")

    async def check_rate_limit(self, tenant_id: str, tier: str) -> Tuple[bool, int, Optional[str]]:
        """
        Checks rate limiting and daily budget for a given tenant.
        
        Returns:
            Tuple[bool, int, Optional[str]]:
                - allowed (bool): True if request is allowed, False otherwise.
                - remaining_tokens (int): Remaining tokens in the bucket (or -1 if bypassed/unlimited).
                - block_reason (str): Reason for blocking ("budget", "rate_limit", or None).
        """
        # Fail open if Redis is not configured/available
        if not self.redis:
            return True, -1, None

        # Resolve tier configuration
        tier_lower = tier.lower()
        tier_config = settings.tiers.get(tier_lower)
        if not tier_config:
            logger.warning(f"Unknown tier '{tier}' requested for tenant '{tenant_id}'. Defaulting to 'free'.")
            tier_config = settings.tiers["free"]

        today_str = date.today().strftime("%Y-%m-%d")
        budget_key = f"ratelimit:budget:{tenant_id}:{today_str}"
        bucket_key = f"ratelimit:tokens:{tenant_id}:{tier_lower}"

        try:
            # 1. Check daily budget limit
            spent_budget_bytes = await self.redis.get(budget_key)
            spent_budget = 0.0
            if spent_budget_bytes:
                spent_budget = float(spent_budget_bytes)

            if spent_budget >= tier_config.daily_budget_usd:
                logger.warning(f"Tenant {tenant_id} exceeded daily budget. Spent: ${spent_budget:.4f}, Limit: ${tier_config.daily_budget_usd:.4f}")
                return False, 0, "budget"

            # 2. Evaluate Token-Bucket using the registered Lua script
            # Calculate refill rate (tokens per second)
            refill_rate = tier_config.rate_limit_per_minute / 60.0
            capacity = tier_config.token_capacity

            if self.lua_script:
                result = await self.lua_script(
                    keys=[bucket_key],
                    args=[capacity, refill_rate, 1]
                )
            else:
                # Fallback: re-register script if it wasn't pre-loaded
                lua_script = self.redis.register_script(TOKEN_BUCKET_LUA)
                result = await lua_script(
                    keys=[bucket_key],
                    args=[capacity, refill_rate, 1]
                )

            allowed_flag, remaining_tokens = result
            allowed = (allowed_flag == 1)
            
            if not allowed:
                return False, 0, "rate_limit"

            return True, remaining_tokens, None

        except Exception as e:
            # Graceful degradation: fail open on Redis errors
            logger.error(f"Error checking rate limit for tenant {tenant_id}: {e}. Failing open.")
            return True, -1, None

    async def increment_budget(self, tenant_id: str, cost: float) -> None:
        """
        Increments the daily budget spent for a given tenant.
        """
        if not self.redis or cost <= 0.0:
            return
        
        today_str = date.today().strftime("%Y-%m-%d")
        budget_key = f"ratelimit:budget:{tenant_id}:{today_str}"
        try:
            new_spent = await self.redis.incrbyfloat(budget_key, cost)
            # Set key to expire in 48 hours to clean up disk storage
            await self.redis.expire(budget_key, 172800)
            logger.info(f"Updated daily spent for tenant {tenant_id}: ${new_spent:.4f}")
        except Exception as e:
            logger.error(f"Failed to increment budget for tenant {tenant_id}: {e}")
            
    async def reset_limits(self, tenant_id: str) -> None:
        """
        Resets token buckets and daily budget for a tenant. Primarily for testing.
        """
        if not self.redis:
            return
        try:
            today_str = date.today().strftime("%Y-%m-%d")
            keys_to_del = [
                f"ratelimit:budget:{tenant_id}:{today_str}",
                f"ratelimit:tokens:{tenant_id}:free",
                f"ratelimit:tokens:{tenant_id}:standard",
                f"ratelimit:tokens:{tenant_id}:premium",
            ]
            await self.redis.delete(*keys_to_del)
            logger.info(f"Limits reset for tenant {tenant_id}.")
        except Exception as e:
            logger.error(f"Failed to reset limits for tenant {tenant_id}: {e}")
