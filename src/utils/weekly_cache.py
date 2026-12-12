# 📡 Trading signals: https://194-242-56-10.sslip.io/m/gh
"""
Weekly Universe Cache Manager

Handles caching of universe selection for the trading week.
- Cache is created at the start of each week using day-1 data
- For Monday start: uses Friday's data
- For other weekday starts: uses previous day's data
- Never uses weekend data
"""

import os
import json
from datetime import datetime, timedelta
from typing import List, Optional, Dict, Any

try:
    import config
except Exception:
    class _Cfg:
        WEEKLY_UNIVERSE_CACHE_ENABLED = True
        WEEKLY_UNIVERSE_CACHE_DIR = "data/cache/weekly_universe"
    config = _Cfg()


def _get_week_start_date(dt: datetime) -> datetime:
    """Get the Monday of the current week."""
    days_since_monday = dt.weekday()
    return dt - timedelta(days=days_since_monday)


def _get_cache_filename(week_start: datetime) -> str:
    """Generate cache filename based on week start date."""
    return f"universe_{week_start.strftime('%Y_%m_%d')}.json"


class WeeklyUniverseCache:
    """
    Manages weekly universe caching.
    
    The universe is cached at the start of each trading week and reused
    throughout the week for consistency.
    """
    
    def __init__(self, cache_dir: Optional[str] = None):
        """Initialize the cache manager."""
        self.enabled = bool(config.WEEKLY_UNIVERSE_CACHE_ENABLED)
        self.cache_dir = cache_dir or str(config.WEEKLY_UNIVERSE_CACHE_DIR)
        
        if self.enabled:
            os.makedirs(self.cache_dir, exist_ok=True)
    
    def get_cached_universe(self) -> Optional[List[str]]:
        """
        Get the cached universe for the current week.
        
        Returns:
            List of symbols if cache exists and is valid, None otherwise
        """
        if not self.enabled:
            return None
        
        week_start = _get_week_start_date(datetime.now())
        cache_file = os.path.join(self.cache_dir, _get_cache_filename(week_start))
        
        if not os.path.exists(cache_file):
            return None
        
        try:
            with open(cache_file, 'r') as f:
                data = json.load(f)
            
            # Validate cache data
            if not isinstance(data, dict) or "symbols" not in data:
                return None
            
            # Check if cache is from current week
            cache_week = data.get("week_start")
            if cache_week != week_start.strftime('%Y-%m-%d'):
                return None
            
            symbols = data.get("symbols", [])
            if not isinstance(symbols, list) or len(symbols) == 0:
                return None
            
            return symbols
            
        except (json.JSONDecodeError, IOError) as e:
            print(f"[WeeklyUniverseCache] Error reading cache: {e}")
            return None
    
    def save_universe(self, symbols: List[str], metadata: Optional[Dict[str, Any]] = None) -> bool:
        """
        Save the universe to cache for the current week.
        
        Args:
            symbols: List of symbols to cache
            metadata: Optional additional metadata to store
        
        Returns:
            True if saved successfully, False otherwise
        """
        if not self.enabled:
            return False
        
        if not symbols:
            return False
        
        week_start = _get_week_start_date(datetime.now())
        cache_file = os.path.join(self.cache_dir, _get_cache_filename(week_start))
        
        data = {
            "week_start": week_start.strftime('%Y-%m-%d'),
            "created_at": datetime.now().isoformat(),
            "symbol_count": len(symbols),
            "symbols": symbols,
        }
        
        if metadata:
            data["metadata"] = metadata
        
        try:
            with open(cache_file, 'w') as f:
                json.dump(data, f, indent=2)
            return True
        except IOError as e:
            print(f"[WeeklyUniverseCache] Error saving cache: {e}")
            return False
    
    def get_cache_info(self) -> Optional[Dict[str, Any]]:
        """
        Get information about the current week's cache.
        
        Returns:
            Dictionary with cache info or None if no cache exists
        """
        if not self.enabled:
            return None
        
        week_start = _get_week_start_date(datetime.now())
        cache_file = os.path.join(self.cache_dir, _get_cache_filename(week_start))
        
        if not os.path.exists(cache_file):
            return None
        
        try:
            with open(cache_file, 'r') as f:
                data = json.load(f)
            
            return {
                "week_start": data.get("week_start"),
                "created_at": data.get("created_at"),
                "symbol_count": data.get("symbol_count", 0),
                "cache_file": cache_file,
            }
        except (json.JSONDecodeError, IOError):
            return None
    
    def invalidate_cache(self) -> bool:
        """
        Invalidate (delete) the current week's cache.
        
        Returns:
            True if cache was deleted, False otherwise
        """
        if not self.enabled:
            return False
        
        week_start = _get_week_start_date(datetime.now())
        cache_file = os.path.join(self.cache_dir, _get_cache_filename(week_start))
        
        if os.path.exists(cache_file):
            try:
                os.remove(cache_file)
                return True
            except IOError as e:
                print(f"[WeeklyUniverseCache] Error deleting cache: {e}")
                return False
        
        return False
    
    def cleanup_old_caches(self, keep_weeks: int = 4):
        """
        Clean up cache files older than specified weeks.
        
        Args:
            keep_weeks: Number of weeks of cache to keep
        """
        if not self.enabled or not os.path.exists(self.cache_dir):
            return
        
        cutoff_date = datetime.now() - timedelta(weeks=keep_weeks)
        
        for filename in os.listdir(self.cache_dir):
            if not filename.startswith("universe_") or not filename.endswith(".json"):
                continue
            
            try:
                # Parse date from filename
                date_str = filename[9:-5]  # Remove "universe_" prefix and ".json" suffix
                file_date = datetime.strptime(date_str, '%Y_%m_%d')
                
                if file_date < cutoff_date:
                    file_path = os.path.join(self.cache_dir, filename)
                    os.remove(file_path)
                    print(f"[WeeklyUniverseCache] Cleaned up old cache: {filename}")
                    
            except (ValueError, IOError) as e:
                print(f"[WeeklyUniverseCache] Error processing {filename}: {e}")


# Global cache instance
_cache_instance: Optional[WeeklyUniverseCache] = None


def get_weekly_universe_cache() -> WeeklyUniverseCache:
    """Get the global weekly universe cache instance."""
    global _cache_instance
    if _cache_instance is None:
        _cache_instance = WeeklyUniverseCache()
    return _cache_instance
