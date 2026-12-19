"""HTTP /video ends when the client goes away while no frames arrive.

A streaming response only notices a closed client on its next write. With the
printer off there are no frames, so every caller that gave up (for example an
ffmpeg reader polling /video) used to leave a server thread and a videoqueue
borrow behind for good. The WebSocket handlers already pass keep_streaming;
this covers the plain HTTP route."""

import contextlib
import socket
import threading

import web as web_module
import web.lib.service as service_mod
from werkzeug.test import EnvironBuilder
from web.lib.service import RunState, ServiceManager

from test_reports_video_and_webserver import API_KEY, _install_app_state, _restore_app_state


def test_http_client_check_follows_the_client_socket():
    server_side, client_side = socket.socketpair()
    try:
        check = web_module._http_client_connected({"werkzeug.socket": server_side})
        assert callable(check)
        assert check() is True, "open and idle"

        client_side.sendall(b"x")
        assert check() is True, "pending client data is not a disconnect"
        assert server_side.recv(1) == b"x", "the check must not consume client data"

        client_side.close()
        assert check() is False, "closed by the client"
    finally:
        server_side.close()


def test_http_client_check_is_skipped_without_a_socket():
    assert web_module._http_client_connected({}) is None


class _QuietVideoQueue:
    """A running video service that never produces a frame (printer off)."""

    def __init__(self):
        self.state = RunState.Running
        self.wanted = True
        self.running = True
        self.persistent = True
        self.video_enabled = True
        self.viewers = 0
        self.viewer_disconnects = 0

    def start(self):
        self.wanted = True

    def stop(self):
        self.wanted = False

    def await_ready(self):
        return True

    def await_stopped(self, timeout=None):
        return True

    def shutdown(self):
        pass

    def viewer_connected(self):
        self.viewers += 1

    def viewer_disconnected(self):
        self.viewers -= 1
        self.viewer_disconnects += 1

    @contextlib.contextmanager
    def tap(self, handler):
        yield self


def test_video_stream_ends_and_releases_the_borrow_when_the_client_leaves(monkeypatch):
    monkeypatch.setattr(service_mod.atexit, "register", lambda fn: None)
    monkeypatch.setattr(service_mod, "_STREAM_POLL_SEC", 0.01)
    mgr = ServiceManager()
    videoqueue = _QuietVideoQueue()
    name = web_module.resolve_video_service_name(0)
    mgr.register(name, videoqueue)

    server_side, client_side = socket.socketpair()
    old_values, old_svc = _install_app_state(
        api_key=API_KEY, login=True, video_supported=True, printer_index=0, svc=mgr,
    )
    environ = EnvironBuilder(path="/video", headers={"X-Api-Key": API_KEY}).get_environ()
    environ["werkzeug.socket"] = server_side
    status = []
    body = []

    def serve():
        app_iter = web_module.app.wsgi_app(environ, lambda s, h, exc_info=None: status.append(s))
        try:
            body.extend(app_iter)
        finally:
            getattr(app_iter, "close", lambda: None)()

    try:
        reader = threading.Thread(target=serve, daemon=True)
        reader.start()

        reader.join(0.3)
        assert reader.is_alive(), "the stream must stay open while the client is connected"
        assert mgr.refs[name] == 1

        client_side.close()
        reader.join(5)
        assert not reader.is_alive(), "the stream must end once the client has gone"
    finally:
        _restore_app_state(old_values, old_svc)
        server_side.close()

    assert status and status[0].startswith("200")
    assert body == []
    assert mgr.refs[name] == 0, "the videoqueue borrow must be released"
    assert videoqueue.viewers == 0
    assert videoqueue.viewer_disconnects == 1
