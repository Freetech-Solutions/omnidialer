import logging
import os

logger = logging.getLogger(__name__)

_gearman_job_servers = os.getenv('GEARMAN_JOB_SERVERS', '')
GEARMAN_JOB_SERVERS = _gearman_job_servers.split('|') if _gearman_job_servers else []
if not GEARMAN_JOB_SERVERS:
    logger.warning('GEARMAN_JOB_SERVERS is not configured; no Gearman job servers available.')

# URL base del canal de OML, sin secret (ej: wss://<oml-host>/channels/omnidialer)
WEBSOCKET_SERVER = os.getenv('WEBSOCKET_SERVER', '')

# Secret compartido entre componentes internos de OML. Se usa para autenticar el canal
# de OML y como clave de acceso a la vista admin.
OML_INTERNAL_SECRET = os.getenv('OML_INTERNAL_SECRET', '')
if not OML_INTERNAL_SECRET:
    logger.warning('OML_INTERNAL_SECRET is not configured; admin login will always be rejected.')
