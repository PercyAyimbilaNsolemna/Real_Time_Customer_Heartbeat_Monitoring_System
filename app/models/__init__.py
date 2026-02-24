"""Domain models for heartbeat events.

Define typed representations for messages and DB rows.
"""

from dataclasses import dataclass
from datetime import datetime
from uuid import UUID


@dataclass
class Heartbeat:
    id: UUID
    customer_id: UUID
    heart_rate: int
    recorded_at: datetime
