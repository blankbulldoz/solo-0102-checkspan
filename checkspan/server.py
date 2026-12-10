import socket
from http.server import ThreadingHTTPServer

from .api import API
from .board import Board
from .exchange import Exchange
from .gate import Gate
from .httpwire import Handler
from .service import Service
from .stores import Stores
from .switch import Routing


class Gateway(ThreadingHTTPServer):
    request_queue_size = 96
    timeout = 1

    def get_request(self):
        sock, addr = super().get_request()
        sock.settimeout(10)
        # Responses are written as status/headers then body; without NODELAY the
        # server Nagle buffer can wait for the client delayed-ACK (~40ms) on
        # every keep-alive POST. The drill's P95 budget depends on tight turns.
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        return sock, addr


def main():
    stores = Stores()
    stores.bootstrap()
    board = Board()
    board.bootstrap()
    with Gateway(('0.0.0.0', 8080), Handler) as gateway:
        gateway.api = API(Service(Routing(stores, board, Gate())), Exchange())
        gateway.serve_forever()


if __name__ == '__main__':
    main()
