from .ag07.api import create_app
from .hub.api import install

# AG-07 (Quality) keeps its original routes under /api/ag07; the Manufacturing AI Hub
# (AG-06 Maintenance + AG-07 mirror, event bus, incidents, RBAC) is mounted under /api/hub.
app = install(create_app())
