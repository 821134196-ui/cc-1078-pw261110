"""线路协议：一帧 = 4 字节大端长度前缀 + JSON 载荷。

DATA 的分片内容用 base64 编码后放进 JSON，整个演示只依赖标准库，
分片只有约 1KB，远低于 UDP 数据报大小限制。

消息类型：
  客户端 -> 接收端
    HELLO:  新文件/重新开始的握手请求
    DATA:   一个文件分片
    FIN:    全部分片发完，请求落盘
  接收端 -> 客户端
    HELLO_ACK / ACK / DONE / ERROR

ERROR 的 code:
    BAD_SESSION   会话不存在或已过期（或端口被别的客户端复用）
    BAD_TOKEN     会话存在但令牌不匹配（端口复用者最常见的失败方式）
    STALE         会话已因闲置超时关闭，要求客户端重新开始
    INCOMPLETE    FIN 到达但分片不全，data.next 是下一个期望序号
    HASH_MISMATCH 重组内容与声明的 sha256 不一致
"""

from __future__ import annotations

import json
import socket
import struct

# 消息类型
HELLO = "HELLO"
HELLO_ACK = "HELLO_ACK"
DATA = "DATA"
ACK = "ACK"
FIN = "FIN"
DONE = "DONE"
ERROR = "ERROR"

MAX_DATAGRAM = 65535


class ProtocolError(Exception):
    """接收端返回 ERROR，或本地协议处理失败。"""

    def __init__(self, code: str, message: str = "", data: dict | None = None):
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.data = data or {}


class RestartRequired(ProtocolError):
    """会话失效（BAD_SESSION / STALE 等），客户端必须从 HELLO 重新开始。"""


def pack(obj: dict) -> bytes:
    payload = json.dumps(obj, separators=(",", ":")).encode("utf-8")
    if len(payload) + 4 > MAX_DATAGRAM:
        raise ValueError("数据报超过 UDP 长度上限")
    return len(payload).to_bytes(4, "big") + payload


def send(sock: socket.socket, addr: tuple[str, int], obj: dict) -> None:
    sock.sendto(pack(obj), addr)


def recv(sock: socket.socket) -> tuple[dict, tuple[str, int]]:
    data, addr = sock.recvfrom(MAX_DATAGRAM)
    if len(data) < 4:
        raise ProtocolError("BAD_FRAME", "数据报短于长度前缀")
    (n,) = struct.unpack(">I", data[:4])
    if n != len(data) - 4:
        raise ProtocolError("BAD_FRAME", "长度前缀与实际载荷不符")
    try:
        obj = json.loads(data[4:].decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtocolError("BAD_FRAME", f"载荷不是合法 JSON: {exc}") from exc
    if not isinstance(obj, dict) or "t" not in obj:
        raise ProtocolError("BAD_FRAME", "缺少消息类型字段 t")
    return obj, addr
