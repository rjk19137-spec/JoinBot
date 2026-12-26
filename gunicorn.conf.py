"""One worker owns polling and drains accepted work on a normal Gunicorn exit."""

import sys

workers = 1
control_socket_disable = True
graceful_timeout = 45


def worker_exit(server, worker):
    bot = sys.modules.get("bot")
    if bot is not None:
        bot.shutdown()
