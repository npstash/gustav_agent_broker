"""Run the broker service in the foreground: ``python -m gustav_agent_broker_service``."""
import sys

from .app import main

sys.exit(main())
