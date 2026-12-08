"""
Backfill único de los índices de OML:CALLS en Redis DB3.

Uso (una vez, antes o justo después de desplegar la versión con índices):

    python backfill_calls_indices.py            # aplica
    python backfill_calls_indices.py --dry-run  # solo cuenta

Recorre con SCAN (acotado a OML:CALLS:PHASE:* y OML:CALLS:RESERVE_TS:*) las
keys creadas por versiones previas y las registra en:

  OML:CALLS:PHASE_IDX:{camp}            SET  phase keys de la campaña
  OML:CALLS:PHASE_IDX:{camp}:{contact}  SET  phase keys del contacto (con TTL)
  OML:CALLS:RESERVE_IDX:{camp}          ZSET contact_id -> epoch de reserva
  OML:CALLS:INDEX                       SET  campañas con llamadas en vuelo

Es idempotente (SADD/ZADD) y seguro con el dialer corriendo.
"""
from __future__ import annotations

import argparse
import logging
import os
import sys
from typing import Optional, Tuple

import redis

logger = logging.getLogger('backfill_calls_indices')

REDIS_DIALER_SERVER = os.getenv('REDIS_DIALER_SERVER', 'redis')
REDIS_DIALER_PORT = int(os.getenv('REDIS_DIALER_PORT', '6379'))
REDIS_DIALER_DB = int(os.getenv('REDIS_DIALER_DB', '3'))
REDIS_USERNAME = os.getenv('REDIS_USERNAME', 'omnileads')
REDIS_PASSWORD = os.getenv('REDIS_PASSWORD', '')

PHASE_PREFIX = 'OML:CALLS:PHASE:'
RESERVE_PREFIX = 'OML:CALLS:RESERVE_TS:'
CALLS_INDEX_KEY = 'OML:CALLS:INDEX'
DEFAULT_PHASE_TTL = 4 * 3600
BATCH = 500


def connect() -> redis.Redis:
    kwargs = {
        'host': REDIS_DIALER_SERVER,
        'port': REDIS_DIALER_PORT,
        'db': REDIS_DIALER_DB,
        'decode_responses': True,
    }
    if REDIS_PASSWORD:
        kwargs['username'] = REDIS_USERNAME or 'omnileads'
        kwargs['password'] = REDIS_PASSWORD
    return redis.Redis(**kwargs)


def parse_phase_key(key: str) -> Optional[Tuple[str, str]]:
    """OML:CALLS:PHASE:{camp}:{contact}[:{callid}] -> (camp, contact)."""
    if not key.startswith(PHASE_PREFIX):
        return None
    parts = key[len(PHASE_PREFIX):].split(':', 2)
    if len(parts) < 2 or not parts[0].isdigit() or not parts[1]:
        return None
    return parts[0], parts[1]


def parse_reserve_key(key: str) -> Optional[Tuple[str, str]]:
    """OML:CALLS:RESERVE_TS:{camp}:{contact} -> (camp, contact)."""
    if not key.startswith(RESERVE_PREFIX):
        return None
    parts = key[len(RESERVE_PREFIX):].split(':', 1)
    if len(parts) != 2 or not parts[0].isdigit() or not parts[1]:
        return None
    return parts[0], parts[1]


def backfill(r: redis.Redis, dry_run: bool = False) -> dict:
    stats = {'phase': 0, 'reserve': 0, 'skipped': 0}

    pipe = r.pipeline()
    pending = 0

    def flush():
        nonlocal pipe, pending
        if pending and not dry_run:
            pipe.execute()
        pipe = r.pipeline()
        pending = 0

    for key in r.scan_iter(match=f'{PHASE_PREFIX}*', count=1000):
        parsed = parse_phase_key(key)
        if not parsed:
            stats['skipped'] += 1
            continue
        camp, contact = parsed
        stats['phase'] += 1
        if dry_run:
            continue
        ttl = r.ttl(key)
        ttl = ttl if ttl and ttl > 0 else DEFAULT_PHASE_TTL
        idx_contact = f'OML:CALLS:PHASE_IDX:{camp}:{contact}'
        pipe.sadd(f'OML:CALLS:PHASE_IDX:{camp}', key)
        pipe.sadd(idx_contact, key)
        pipe.expire(idx_contact, ttl)
        pipe.sadd(CALLS_INDEX_KEY, camp)
        pending += 1
        if pending >= BATCH:
            flush()
    flush()

    for key in r.scan_iter(match=f'{RESERVE_PREFIX}*', count=1000):
        parsed = parse_reserve_key(key)
        if not parsed:
            stats['skipped'] += 1
            continue
        camp, contact = parsed
        try:
            ts = int(r.get(key) or 0)
        except (TypeError, ValueError):
            stats['skipped'] += 1
            continue
        if ts <= 0:
            stats['skipped'] += 1
            continue
        stats['reserve'] += 1
        if dry_run:
            continue
        pipe.zadd(f'OML:CALLS:RESERVE_IDX:{camp}', {contact: ts})
        pending += 1
        if pending >= BATCH:
            flush()
    flush()
    return stats


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dry-run', action='store_true')
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=os.getenv('PYTHON_LOGLEVEL', 'INFO'),
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    )
    r = connect()
    r.ping()
    stats = backfill(r, dry_run=args.dry_run)
    logger.info(
        '%s: phase_keys=%s reserve_ts=%s skipped=%s',
        'DRY-RUN' if args.dry_run else 'BACKFILL OK',
        stats['phase'], stats['reserve'], stats['skipped'],
    )
    return 0


if __name__ == '__main__':
    sys.exit(main())
