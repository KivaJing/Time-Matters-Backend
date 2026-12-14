"""Matched scheduler policy controls. No Kafka or model calls in this module."""
from collections import deque
from dataclasses import dataclass
import math
import time

POLICIES = ('fifo', 'severity_priority', 'priority_coalesce', 'hybrid')
ROUTING_MODES = ('fixed', 'dynamic')
RATE_MODES = ('rolling', 'token_bucket')
DENIAL_MODES = ('drop', 'wait', 'fallback', 'fallback_wait')
SEVERITY = {'VERY_HIGH': 3, 'HIGH': 2, 'MEDIUM': 1, 'LOW': 0}


@dataclass(frozen=True)
class Policy:
    name: str = 'hybrid'
    routing: str = 'dynamic'
    rate_mode: str = 'rolling'
    denial: str = 'drop'
    max_wait_sec: float = 3.0
    evidence_weight: float | None = None
    reservation_ratio: float = 0.0

    def __post_init__(self):
        if self.name not in POLICIES or self.routing not in ROUTING_MODES or self.rate_mode not in RATE_MODES or self.denial not in DENIAL_MODES:
            raise ValueError('Invalid scheduler policy configuration')
        if not math.isfinite(self.max_wait_sec) or not 0 < self.max_wait_sec <= 60:
            raise ValueError('Invalid bounded wait')
        if self.evidence_weight is not None and (not math.isfinite(self.evidence_weight) or not 0 <= self.evidence_weight <= 2):
            raise ValueError('Evidence multiplier must be in [0,2]')
        if not math.isfinite(self.reservation_ratio) or not 0 <= self.reservation_ratio < 1:
            raise ValueError('Reservation ratio must be in [0,1)')
        if self.reservation_ratio and self.rate_mode != 'token_bucket':
            raise ValueError('Reservation requires token_bucket')

    @classmethod
    def from_env(cls, env):
        weight = env.get('REVISION_EVIDENCE_WEIGHT', '')
        return cls(env.get('REVISION_SCHEDULER_POLICY','hybrid'), env.get('REVISION_ROUTING','dynamic'),
                   env.get('REVISION_RATE_MODE','rolling'), env.get('REVISION_DENIAL','drop'),
                   float(env.get('REVISION_MAX_WAIT_SEC','3')), float(weight) if weight else None,
                   float(env.get('REVISION_RESERVATION_RATIO','0')))

    @property
    def coalesces(self):
        return self.name in ('priority_coalesce','hybrid')

    @property
    def priority_filter(self):
        return self.name == 'hybrid'

    @property
    def cooldown(self):
        return self.name == 'hybrid'

    def key(self, original_key, event):
        return original_key if self.coalesces else (*original_key,event['semantic_event_id'])

    def order(self, score, entry):
        tie = (entry['arrived_at'],entry['partition'],entry['offset'])
        if self.name == 'fifo':
            return tie
        if self.name in ('severity_priority','priority_coalesce'):
            return (-SEVERITY.get(entry['semantic_event'].get('severity'),-1), *tie)
        return (-score, *tie)

    def resolve(self, preferred, severity, full_available, fast_available, waited_sec):
        """Return (route, disposition, reason). Does not consume capacity."""
        if self.denial in ('wait','fallback_wait') and waited_sec >= self.max_wait_sec:
            return preferred,'drop','scheduler_wait_deadline'
        if preferred not in ('llm','fast_llm'):
            return preferred,'send',None
        if (preferred=='llm' and full_available) or (preferred=='fast_llm' and fast_available):
            return preferred,'send',None
        if (self.denial in ('fallback','fallback_wait') and preferred=='llm'
                and severity in ('HIGH','VERY_HIGH') and fast_available):
            return 'fast_llm','send','full_rate_limit_fallback'
        if self.denial in ('wait','fallback_wait') and waited_sec < self.max_wait_sec:
            return preferred,'wait','route_budget_unavailable'
        return preferred,'drop','global_rate_limit' if preferred=='llm' else 'fast_global_rate_limit'


class TokenBucket:
    """Capacity=rate; continuous refill; starts full; one token per ACKed request.
    Called serially by the single scheduler thread. Clock is monotonic.
    """
    def __init__(self, rate, clock=time.monotonic, reservation_ratio=0.0):
        if not math.isfinite(rate) or rate < 1:
            raise ValueError('Token-bucket rate must be finite and at least one')
        if (not math.isfinite(reservation_ratio) or not 0 <= reservation_ratio < 1
                or rate * (1 - reservation_ratio) < 1):
            raise ValueError('Reservation must leave capacity for one shared request')
        self.rate = rate
        self.reservation_ratio = float(reservation_ratio)
        self.protected_floor = rate * self.reservation_ratio
        self.clock = clock
        self.tokens = float(rate)
        self.last = clock()

    def required_tokens(self, severity=None):
        return 1.0 if str(severity).upper() == 'VERY_HIGH' else 1.0 + self.protected_floor

    def available(self, severity=None):
        now = self.clock()
        if now < self.last: raise ValueError('Non-monotonic rate clock')
        self.tokens = min(self.rate, self.tokens + (now-self.last)*self.rate)
        self.last = now
        return self.tokens >= self.required_tokens(severity)

    def snapshot(self, severity, eligible):
        """Record the just-evaluated token state without another clock read."""
        return dict(tokens=self.tokens, capacity=self.rate, floor=self.protected_floor,
                    required=self.required_tokens(severity), eligible=bool(eligible),
                    blocked_by_reservation=bool(self.tokens >= 1.0 and not eligible))

    def append(self, _timestamp, severity=None):
        if not self.available(severity): raise RuntimeError('Token consumed without capacity')
        self.tokens -= 1.0


def budget(mode, rate, reservation_ratio=0.0):
    if not math.isfinite(rate) or rate < 1:
        raise ValueError('Rate must be finite and at least one')
    if mode=='token_bucket': return TokenBucket(rate, reservation_ratio=reservation_ratio)
    if mode=='rolling' and reservation_ratio == 0: return deque()
    raise ValueError('Unknown rate mode')
