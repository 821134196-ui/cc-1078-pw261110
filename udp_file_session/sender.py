"""UDP 文件片段发送端（客户端）。

一个 Uploader 对应一个文件传输；传输身份是 HELLO 握手拿到的
(session_id, token)，与本地 UDP 端口解绑——rebind() 换端口后，
后续分片仍属于同一个文件。
"""

from __future__ import annotations

import base64
import hashlib
import os
import socket
import time

from . import protocol as p
from .protocol import ACK, DONE, ERROR, FIN, HELLO, HELLO_ACK

# 收到这些错误码时，本会话已不可恢复，必须重新 HELLO
RESTART_CODES = {"BAD_SESSION", "STALE", "BAD_TOKEN", "HASH_MISMATCH"}
# 这个错误码表示会话还有效，只是分片没发全，从 next 继续即可
RESUME_CODES = {"INCOMPLETE"}


class RestartRequired(p.ProtocolError):
    """会话失效，客户端必须从 HELLO 重新开始整个文件。"""


class Uploader:
    def __init__(
        self,
        server_addr: tuple[str, int],
        filepath: str,
        chunk_size: int = 1024,
        timeout: float = 2.0,
        max_retries: int = 5,
        log: callable = print,
    ):
        self.server_addr = server_addr
        self.filepath = filepath
        self.chunk_size = chunk_size
        self.timeout = timeout
        self.max_retries = max_retries
        self.log = log

        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.settimeout(timeout)

        self.sid: str | None = None
        self.token: str | None = None
        self.total: int = 0
        self.sha256: str = ""
        self.size: int = 0
        self._chunks: list[bytes] = []

    @property
    def local_port(self) -> int:
        return self.sock.getsockname()[1]

    def rebind(self, target_port: int | None = None) -> int:
        """关闭当前套接字并换一个本地端口（演示“同一客户端换端口”）。

        target_port 给定时强制绑定该端口（用于让第二个客户端复用旧端口）；
        绑定失败或恰好与原端口相同则自动换一个临时端口。
        """
        old_port = self.local_port
        self.sock.close()
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if target_port is not None:
            try:
                self.sock.bind(("127.0.0.1", target_port))
            except OSError:
                self.sock.bind(("127.0.0.1", 0))
        else:
            self.sock.bind(("127.0.0.1", 0))
        if self.sock.getsockname()[1] == old_port:
            self.sock.close()
            self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.sock.bind(("127.0.0.1", 0))
        self.sock.settimeout(self.timeout)
        self.log(f"[send] 本地端口 {old_port} -> {self.local_port}（会话身份不变: sid={_short(self.sid)}）")
        return self.local_port

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass

    # ------------------------------------------------------------------ #
    def _roundtrip(self, msg: dict, expect_types: set[str]) -> dict:
        """发一帧等一帧，超时按 max_retries 重传；把 ERROR 转成异常。"""
        last_exc: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            p.send(self.sock, self.server_addr, msg)
            try:
                reply, _ = p.recv(self.sock)
            except socket.timeout as exc:
                last_exc = exc
                self.log(f"[send] 等待 {sorted(expect_types)} 超时（第 {attempt} 次），重传")
                continue
            if reply.get("t") == ERROR:
                code = reply.get("code", "?")
                if code in RESTART_CODES:
                    raise RestartRequired(code, reply.get("msg", ""), reply)
                raise p.ProtocolError(code, reply.get("msg", ""), reply)
            if reply.get("t") in expect_types:
                return reply
            last_exc = p.ProtocolError("UNEXPECTED", f"收到 {reply.get('t')}，期望 {expect_types}")
            self.log(f"[send] {last_exc}")
        raise TimeoutError(f"重传 {self.max_retries} 次仍无响应: {last_exc}")

    # ------------------------------------------------------------------ #
    def start(self) -> None:
        """HELLO 握手：建立新会话（也是“重新开始”的入口）。"""
        with open(self.filepath, "rb") as f:
            data = f.read()
        self._chunks = [data[i : i + self.chunk_size] for i in range(0, len(data), self.chunk_size)]
        if not self._chunks:  # 空文件也给一个空分片
            self._chunks = [b""]
        self.total = len(self._chunks)
        self.size = len(data)
        self.sha256 = hashlib.sha256(data).hexdigest()

        reply = self._roundtrip(
            {
                "t": HELLO,
                "name": os.path.basename(self.filepath),
                "total": self.total,
                "size": self.size,
                "chunk_size": self.chunk_size,
                "sha256": self.sha256,
            },
            {HELLO_ACK},
        )
        self.sid = reply["sid"]
        self.token = reply["token"]
        self.log(
            f"[send] 会话建立 sid={_short(self.sid)} token={self.token[:4]}… "
            f"共 {self.total} 片，临时文件 {reply.get('part')}"
        )

    def send_seq(self, seq: int) -> int:
        """发送单个分片并等待 ACK，返回接收端连续确认的 next。"""
        msg = {
            "t": "DATA",
            "sid": self.sid,
            "token": self.token,
            "seq": seq,
            "d": base64.b64encode(self._chunks[seq]).decode("ascii"),
        }
        reply = self._roundtrip(msg, {ACK})
        return int(reply["next"])

    def finish(self) -> str:
        """发 FIN，等待 DONE，返回落盘路径。"""
        reply = self._roundtrip(
            {"t": FIN, "sid": self.sid, "token": self.token, "sha256": self.sha256},
            {DONE},
        )
        return reply["path"]

    # ------------------------------------------------------------------ #
    def upload_full(self, max_restarts: int = 5) -> str:
        """整文件上传；遇到可恢复会话失效时自动重新 HELLO 并重发。

        返回 (最终落盘路径, 重启次数)。
        """
        restarts = 0
        while True:
            self.start()
            try:
                for seq in range(self.total):
                    self.send_seq(seq)
                path = self.finish()
                return path, restarts
            except RestartRequired as exc:
                restarts += 1
                if restarts > max_restarts:
                    raise
                self.log(
                    f"[send] 接收端要求重新开始（{exc.code}: {exc.message}）；"
                    f"第 {restarts} 次重新 HELLO 并重发整个文件"
                )
                time.sleep(0.05)

    def upload_range(self, lo: int, hi: int) -> None:
        """发送序号区间 [lo, hi)，供演示脚本精细控制节奏。"""
        for seq in range(lo, hi):
            self.send_seq(seq)


def _short(sid: str | None) -> str:
    return (sid or "?")[:8]
