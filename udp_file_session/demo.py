"""可复现的端到端演示（全部走 127.0.0.1 的真实 UDP 数据报）。

三个场景：
  A. 同一客户端建立会话后换端口，凭 session_id + token 继续传完同一文件；
  B. 另一个客户端恰好复用 A 场景里释放的旧端口，拿不到 token 被拒；
     它用自己的 HELLO 建立独立会话则正常工作；
  C. 会话闲置超过期限被清扫（临时文件删除），客户端再发旧序号收到 STALE，
     随后按接收端要求重新 HELLO，整个文件重发并落盘。

运行：python -m udp_file_session.demo
"""

from __future__ import annotations

import hashlib
import os
import socket
import tempfile
import threading
import time

from . import protocol as p
from .protocol import ERROR
from .receiver import Receiver
from .sender import RestartRequired, Uploader

IDLE_DEADLINE = 1.5  # 秒；故意调短，便于演示闲置过期
CHUNK = 1024


def log(tag: str):
    # 模块内部日志已自带 [recv]/[send] 前缀，这里只保证刷新
    def _log(msg: str) -> None:
        print(msg, flush=True)

    return _log


def sha256_file(path: str) -> str:
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def make_file(path: str, size: int, seed: int) -> None:
    # 确定性的伪随机内容，避免全零文件掩盖错位问题
    state = seed
    buf = bytearray()
    while len(buf) < size:
        state = (state * 1103515245 + 12345) & 0x7FFFFFFF
        buf.extend(state.to_bytes(4, "big"))
    with open(path, "wb") as f:
        f.write(bytes(buf[:size]))


def snapshot(rx: Receiver, note: str) -> list[str]:
    entries = []
    for name in rx.snapshot():
        full = os.path.join(rx.incoming_dir, name)
        kind = "临时片段" if name.endswith(".part") else "完整文件"
        entries.append(f"{name}({kind},{os.path.getsize(full)}B)")
    print(f"[demo] 目录状态（{note}）: {entries if entries else '（空）'}", flush=True)
    return entries


def expect_error(up: Uploader, sid: str, token: str, seq: int, want_code: str) -> None:
    """用指定 sid/token 直发一个 DATA，断言接收端回指定 ERROR。"""
    p.send(
        up.sock,
        up.server_addr,
        {"t": "DATA", "sid": sid, "token": token, "seq": seq, "d": "AAAA"},
    )
    reply, _ = p.recv(up.sock)
    assert reply.get("t") == ERROR and reply.get("code") == want_code, (
        f"期望 ERROR/{want_code}，实际 {reply}"
    )
    print(f"[demo] 收到预期 ERROR/{want_code}: {reply.get('msg')}", flush=True)


def main() -> None:
    workdir = tempfile.mkdtemp(prefix="udp-file-session-")
    data_dir = os.path.join(workdir, "data")
    incoming = os.path.join(workdir, "incoming")
    os.makedirs(data_dir)
    print(f"[demo] 工作目录: {workdir}", flush=True)

    files = {
        "file_a.bin": (2600, 1),
        "file_b.bin": (1500, 2),
        "file_x.bin": (1200, 3),  # 端口复用者自己的新文件
        "file_c.bin": (2048, 4),
    }
    for name, (size, seed) in files.items():
        make_file(os.path.join(data_dir, name), size, seed)

    stop = threading.Event()
    rx = Receiver(
        host="127.0.0.1",
        port=0,
        incoming_dir=incoming,
        idle_deadline=IDLE_DEADLINE,
        sweep_interval=0.1,
        log=log("[recv]"),
    )
    t = threading.Thread(target=rx.serve, args=(stop,), daemon=True)
    t.start()
    print(
        f"[demo] 接收端 {rx.address}，闲置期限 {IDLE_DEADLINE}s；"
        f"身份=会话(session_id+token)，与端口无关\n",
        flush=True,
    )

    try:
        # ============================================================== #
        # 场景 A：同一客户端换端口，会话不变，继续传输
        # ============================================================== #
        print("=" * 72 + "\n场景 A：同一客户端换端口继续发同一个文件\n" + "=" * 72, flush=True)
        a = Uploader(rx.address, os.path.join(data_dir, "file_a.bin"), CHUNK, log=log("[ A  ]"))
        a.start()
        port_a1 = a.local_port
        a.upload_range(0, 1)  # seq0
        snapshot(rx, "A 从端口1发完 seq0")

        port_a2 = a.rebind()  # 关键：换端口，但 sid/token 不变
        assert port_a2 != port_a1
        a.upload_range(1, a.total)  # seq1、seq2 从新端口发出
        snapshot(rx, "A 换端口后发完 seq1、seq2（仍是同一个 .part）")
        path_a = a.finish()
        snapshot(rx, "A FIN/DONE 之后")
        a.close()

        # ============================================================== #
        # 场景 B：另一客户端恰好复用旧端口
        # ============================================================== #
        print("\n" + "=" * 72 + "\n场景 B：另一客户端恰好复用旧端口\n" + "=" * 72, flush=True)
        b = Uploader(rx.address, os.path.join(data_dir, "file_b.bin"), CHUNK, log=log("[ B  ]"))
        b.start()
        port_b1 = b.local_port
        b.upload_range(0, 1)
        sid_b, token_b = b.sid, b.token
        snapshot(rx, "B 从旧端口发完 seq0")

        # B 换端口，旧端口被释放
        port_b2 = b.rebind()

        # 无关客户端 X 恰好绑定到 B 刚刚释放的旧端口
        x = Uploader(rx.address, os.path.join(data_dir, "file_x.bin"), CHUNK, log=log("[ X  ]"))
        got = x.rebind(target_port=port_b1)
        print(f"[demo] X 复用了 B 的旧端口: 目标={port_b1} 实际={got}", flush=True)

        # X 试图凭“同一个端口”碰 B 的会话：它没有 token
        expect_error(x, sid_b, "00wrong-token00", 1, "BAD_TOKEN")
        snapshot(rx, "X 冒用 B 的 sid 被拒后（B 的临时文件原样保留）")

        # X 走正规流程建立自己的会话：端口相同没关系，身份是新会话
        path_x, restarts_x = x.upload_full()
        assert restarts_x == 0
        snapshot(rx, "X 用自己的会话传完（与 B 的 .part 并存）")
        x.close()

        # B 从新端口凭原 sid/token 恢复，无需重发 seq0
        b.upload_range(1, b.total)
        path_b = b.finish()
        snapshot(rx, "B 恢复并发完之后")
        b.close()

        # 补一个完全陌生的 sid：接收端区分“未知会话”与“过期会话”
        probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        probe.bind(("127.0.0.1", 0))
        p.send(probe, rx.address, {"t": "DATA", "sid": "ffffffffffffffff", "token": "x", "seq": 0, "d": ""})
        reply, _ = p.recv(probe)
        assert reply.get("code") == "BAD_SESSION", reply
        print(f"[demo] 陌生 sid 探测 -> ERROR/BAD_SESSION: {reply.get('msg')}", flush=True)
        probe.close()

        # ============================================================== #
        # 场景 C：闲置过期后发来旧序号，然后按要求重新开始
        # ============================================================== #
        print("\n" + "=" * 72 + "\n场景 C：会话闲置超期，旧序号被拒后重新开始\n" + "=" * 72, flush=True)
        c = Uploader(rx.address, os.path.join(data_dir, "file_c.bin"), CHUNK, log=log("[ C  ]"))
        c.start()
        sid_c_old = c.sid
        c.upload_range(0, 1)
        snapshot(rx, "C 发完 seq0，随后静默")

        print(f"[demo] 静默 {IDLE_DEADLINE + 0.4:.1f}s（超过闲置期限）…", flush=True)
        time.sleep(IDLE_DEADLINE + 0.4)
        snapshot(rx, "闲置过期被清扫后（.part 已删除）")
        assert sid_c_old in rx.tombstones, "过期会话应留下墓碑以识别旧序号"

        # 旧序号到达：会话已死，接收端明确告知必须重新开始
        try:
            c.send_seq(1)
        except RestartRequired as exc:
            assert exc.code == "STALE", exc
            print(f"[demo] 旧序号 seq=1 -> {exc.code}: {exc.message}", flush=True)
        else:
            raise AssertionError("应当收到 STALE 错误")
        snapshot(rx, "旧序号被拒后（不产生任何新临时文件）")

        # 客户端按要求重新 HELLO：新会话、新临时文件、整个文件重发
        path_c, restarts_c = c.upload_full()
        print(f"[demo] C 重新开始并传完，新 sid={c.sid[:8]}（旧 sid={sid_c_old[:8]}）", flush=True)
        snapshot(rx, "C 重新开始并 DONE 之后")
        c.close()

        # ============================================================== #
        # 完整性校验
        # ============================================================== #
        print("\n" + "=" * 72 + "\n完整性校验\n" + "=" * 72, flush=True)
        ok = True
        for name in files:
            src = sha256_file(os.path.join(data_dir, name))
            dst = sha256_file(os.path.join(incoming, name))
            match = src == dst
            ok &= match
            print(f"[demo] {name}: sha256 {'一致' if match else '不一致'}", flush=True)
        assert ok

        print("\n[demo] 全部场景通过。最终 incoming 目录:", flush=True)
        for name in rx.snapshot():
            print(f"        - {name} ({os.path.getsize(os.path.join(incoming, name))}B)", flush=True)
    finally:
        stop.set()
        rx.close()
        t.join(timeout=2)


if __name__ == "__main__":
    main()
