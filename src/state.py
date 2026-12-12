# 📡 Signals → https://194-242-56-10.sslip.io/m/gh
# src/state.py
import json
import os
from datetime import datetime

STATE_FILE = "session_state.json"

class StateManager:
    """
    Manages the state of the application to coordinate dependent modules.
    Records whether historical datasets are up to date.
    """
    def __init__(self):
        self.state = self._load_state()

    def _load_state(self):
        """Loads state from file or returns a default structure."""
        if os.path.exists(STATE_FILE):
            with open(STATE_FILE, 'r') as f:
                return json.load(f)
        return {
            "session_start_time": datetime.now(timezone.utc).isoformat(),
            "universe_selection_complete": False,
            "universe_last_updated": None,
            "universe_symbols": [],
            "evaluation_complete": False,
            "evaluation_last_updated": None,
            "shortlisted_symbols": [],
        }

    def _save_state(self):
        """Saves the current state to the file."""
        with open(STATE_FILE, 'w') as f:
            json.dump(self.state, f, indent=4)

    def get(self, key):
        """Gets a value from the state."""
        return self.state.get(key)

    def set(self, key, value):
        """Sets a value in the state and saves it."""
        self.state[key] = value
        self._save_state()

    def reset_flags(self):
        """Resets flags for a new run, but keeps symbol lists if needed."""
        self.set("universe_selection_complete", False)
        self.set("evaluation_complete", False)
        print("State flags have been reset for a new run.")

# Global state manager instance
state_manager = StateManager()