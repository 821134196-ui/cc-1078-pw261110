"""UDP 文件片段接收端。

会话表以 session_id 为键（而不是客户端地址/端口）：
  * 同一客户端换端口后，只要带着正确的 session_id + token，传输继续；
  * 另一个客户端恰好复用旧端口，因为拿不到 token，被拒绝且不影响原会话；
  * 会话闲置超过 idle_deadline 后被清扫，临时文件删除，旧序号再到达时
    返回 STALE，明确要求客户端从 HELLO 重新开始。
"""

from __future__ import annotations

import base64
import hashlib
import os
import secrets
import socket
import threading
import time
from dataclasses import dataclass, field

from . import protocol as p
from .protocol import ACK, DATA, DONE, ERROR, FIN, HELLO, HELLO_ACK, ProtocolError

PART_SUFFIX = ".part"  # 临时文件后缀


@dataclass
class Session:
    sid: str
    token: str
    filename: str          # 仅取 basename，禁止路径穿越
    total: int             # 总分片数
    chunk_size: int        # 协商的分片大小（决定每个序号的写入偏移）
    part_path: str
    final_path: str
    addr: tuple[str, int]  # 最近一次来信地址（端口可以变化）
    created_at: float
    last_seen: float
    received: set[int] = field(default_factory=set)
    file_obj: object | None = None

    @property
    def next_seq(self) -> int:
        """从 0 起第一个仍缺失的分片序号（连续确认的下一个）。"""
        nxt = 0
        while nxt in self.received:
            nxt += 1
        return nxt

    def describe(self) -> str:
        return f"{self.filename}(sid={self.sid[:8]}, {len(self.received)}/{self.total})"


class Receiver:
    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 0,
        incoming_dir: str = "incoming",
        idle_deadline: float = 1.5,
        sweep_interval: float = 0.1,
        log: callable = print,
    ):
        self.host = host
        self.incoming_dir = os.path.abspath(incoming_dir)
        os.makedirs(self.incoming_dir, exist_ok=True)
        self.idle_deadline = idle_deadline
        self.sweep_interval = sweep_interval
        self.log = log

        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind((host, port))
        self.sock.settimeout(sweep_interval)

        self.sessions: dict[str, Session] = {}
        # 已过期会话的墓碑：sid -> 过期时间，用来把“旧序号”和“未知会话”区分开
        self.tombstones: dict[str, float] = {}
        self._closed = False
        self._lock = threading.Lock()

    @property
    def address(self) -> tuple[str, int]:
        return self.sock.getsockname()

    # ------------------------------------------------------------------ #
    # 公开 API
    # ------------------------------------------------------------------ #
    def serve(self, stop_event: threading.Event | None = None) -> None:
        """收包主循环；stop_event 置位或 close() 后退出。"""
        stop_event = stop_event or threading.Event()
        last_sweep = time.monotonic()
        while not self._closed and not stop_event.is_set():
            try:
                msg, addr = p.recv(self.sock)
            except socket.timeout:
                pass
            except ProtocolError as exc:
                self.log(f"[recv] 丢弃坏帧: {exc}")
            except OSError:
                break
            else:
                try:
                    self._dispatch(msg, addr)
                except Exception as exc:  # 单个坏请求不能拖垮接收端
                    self.log(f"[recv] 处理 {msg.get('t')} 时出错: {exc!r}")

            now = time.monotonic()
            if now - last_sweep >= self.sweep_interval:
                self._sweep_idle(now)
                last_sweep = now

    def close(self) -> None:
        self._closed = True
        with self._lock:
            for sess in self.sessions.values():
                if sess.file_obj is not None:
                    sess.file_obj.close()
        try:
            self.sock.close()
        except OSError:
            pass

    def snapshot(self) -> list[str]:
        """incoming 目录当前状态（临时文件 + 已完成文件），按文件名排序。"""
        if not os.path.isdir(self.incoming_dir):
            return []
        return sorted(os.listdir(self.incoming_dir))

    # ------------------------------------------------------------------ #
    # 消息分发
    # ------------------------------------------------------------------ #
    def _dispatch(self, msg: dict, addr: tuple[str, int]) -> None:
        t = msg.get("t")
        if t == HELLO:
            self._handle_hello(msg, addr)
        elif t in (DATA, FIN):
            self._handle_data_flow(msg, addr)
        else:
            self._error(addr, "BAD_FRAME", f"未知消息类型 {t!r}")

    def _handle_hello(self, msg: dict, addr: tuple[str, int]) -> None:
        name = os.path.basename(str(msg.get("name", "file.bin")))
        try:
            total = int(msg["total"])
            size = int(msg["size"])
            chunk_size = int(msg["chunk_size"])
            sha = str(msg["sha256"])
        except (KeyError, TypeError, ValueError):
            self._error(addr, "BAD_FRAME", "HELLO 缺少 total/size/chunk_size/sha256 或类型错误")
            return
        if total <= 0 or chunk_size <= 0:
            self._error(addr, "BAD_FRAME", "total 与 chunk_size 必须为正数")
            return

        sid = secrets.token_hex(8)
        token = secrets.token_hex(8)
        part_path = os.path.join(self.incoming_dir, f"{name}.{sid[:8]}{PART_SUFFIX}")
        final_path = os.path.join(self.incoming_dir, name)
        now = time.monotonic()
        # 预分配完整大小，之后每个分片按 seq * chunk_size 定位，允许乱序到达
        with open(part_path, "wb") as f:
            f.truncate(size)
        sess = Session(
            sid=sid,
            token=token,
            filename=name,
            total=total,
            chunk_size=chunk_size,
            part_path=part_path,
            final_path=final_path,
            addr=addr,
            created_at=now,
            last_seen=now,
            file_obj=open(part_path, "r+b"),
        )
        with self._lock:
            self.sessions[sid] = sess
            self.tombstones.pop(sid, None)
        self.log(f"[recv] 新会话 {sess.describe()} 来自 {addr[0]}:{addr[1]} -> {part_path}")
        p.send(
            self.sock,
            addr,
            {
                "t": HELLO_ACK,
                "sid": sid,
                "token": token,
                "next": 0,
                "part": os.path.basename(part_path),
            },
        )

    def _handle_data_flow(self, msg: dict, addr: tuple[str, int]) -> None:
        sid = str(msg.get("sid", ""))
        token = str(msg.get("token", ""))
        with self._lock:
            sess = self.sessions.get(sid)
            if sess is None:
                # 区分“曾经存在但闲置过期”与“完全陌生的会话 id”
                if sid in self.tombstones:
                    self._error(
                        addr,
                        "STALE",
                        "会话已因闲置超时关闭，临时文件已删除，请从 HELLO 重新开始",
                        {"sid": sid},
                    )
                else:
                    self._error(
                        addr,
                        "BAD_SESSION",
                        "未知会话（端口变化本身不建立身份），请先发 HELLO",
                        {"sid": sid},
                    )
                return

            if not secrets.compare_digest(token, sess.token):
                # 典型场景：另一个客户端恰好复用了旧端口，但拿不到 token
                self.log(
                    f"[recv] 拒绝 {addr[0]}:{addr[1]} 访问 {sess.describe()}："
                    f"token 不匹配（疑似端口复用的无关客户端）"
                )
                self._error(
                    addr,
                    "BAD_TOKEN",
                    "令牌不匹配；该端口上的传输属于另一个会话，请用你自己的 HELLO 新建会话",
                    {"sid": sid},
                )
                return

            sess.addr = addr
            sess.last_seen = time.monotonic()

            if msg["t"] == DATA:
                self._apply_data(sess, msg)
            else:
                self._apply_fin(sess, msg)

    # ------------------------------------------------------------------ #
    # 分片 / 完成处理
    # ------------------------------------------------------------------ #
    def _apply_data(self, sess: Session, msg: dict) -> None:
        try:
            seq = int(msg["seq"])
            chunk = base64.b64decode(msg["d"], validate=True)
        except (KeyError, TypeError, ValueError):
            self._error(sess.addr, "BAD_FRAME", "DATA 缺少 seq/d 或 base64 非法", {"sid": sess.sid})
            return
        if not (0 <= seq < sess.total):
            self._error(
                sess.addr,
                "BAD_FRAME",
                f"序号 {seq} 越界，合法范围 0..{sess.total - 1}",
                {"sid": sess.sid},
            )
            return

        if seq in sess.received:
            # 重复分片（重传）：幂等，再 ACK 一次即可
            self.log(f"[recv] {sess.describe()} 重复分片 seq={seq}，幂等忽略")
        else:
            sess.received.add(seq)
            sess.file_obj.seek(seq * sess.chunk_size)
            sess.file_obj.write(chunk)
            sess.file_obj.flush()
            self.log(
                f"[recv] {sess.describe()} 收下 seq={seq}（{len(chunk)}B）"
                f" 来自 {sess.addr[0]}:{sess.addr[1]}"
            )

        p.send(
            self.sock,
            sess.addr,
            {"t": ACK, "sid": sess.sid, "seq": seq, "next": sess.next_seq},
        )

    def _apply_fin(self, sess: Session, msg: dict) -> None:
        nxt = sess.next_seq
        if nxt < sess.total:
            self.log(f"[recv] {sess.describe()} FIN 过早，下一个期望 seq={nxt}")
            self._error(
                sess.addr,
                "INCOMPLETE",
                f"仍缺少从 seq={nxt} 起的分片，会话仍有效，继续传输而不是重新开始",
                {"sid": sess.sid, "next": nxt},
            )
            return

        sess.file_obj.flush()
        sess.file_obj.close()
        sess.file_obj = None

        with open(sess.part_path, "rb") as f:
            digest = hashlib.sha256(f.read()).hexdigest()
        expected = str(msg.get("sha256", ""))
        if digest != expected:
            # 保留临时文件，便于排查；要求客户端重新开始整个文件
            sess.file_obj = open(sess.part_path, "r+b")
            self._error(
                sess.addr,
                "HASH_MISMATCH",
                "校验和不一致，请从 HELLO 重新开始整个文件",
                {"sid": sess.sid},
            )
            return

        os.replace(sess.part_path, sess.final_path)
        self.sessions.pop(sess.sid, None)
        self.log(f"[recv] {sess.describe()} 完成，落盘 -> {sess.final_path}")
        p.send(
            self.sock,
            sess.addr,
            {"t": DONE, "sid": sess.sid, "path": sess.final_path},
        )

    # ------------------------------------------------------------------ #
    # 闲置清扫
    # ------------------------------------------------------------------ #
    def _sweep_idle(self, now: float) -> None:
        expired = [
            sid
            for sid, sess in self.sessions.items()
            if now - sess.last_seen > self.idle_deadline
        ]
        for sid in expired:
            sess = self.sessions.pop(sid)
            if sess.file_obj is not None:
                try:
                    sess.file_obj.close()
                except OSError:
                    pass
            try:
                os.remove(sess.part_path)
            except FileNotFoundError:
                pass
            self.tombstones[sid] = now
            self.log(
                f"[recv] 会话 {sess.describe()} 闲置超过 {self.idle_deadline}s，"
                f"删除临时文件 {os.path.basename(sess.part_path)}"
            )
        # 墓碑只保留一小段时间，避免无限增长
        stale = [s for s, ts in self.tombstones.items() if now - ts > 60]
        for s in stale:
            self.tombstones.pop(s, None)

    # ------------------------------------------------------------------ #
    def _error(self, addr: tuple[str, int], code: str, message: str, data: dict | None = None) -> None:
        p.send(self.sock, addr, {"t": ERROR, "code": code, "msg": message, **(data or {})})
