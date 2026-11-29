"""命令行入口。

接收端：
    python -m udp_file_session recv --port 9000 --incoming ./incoming \
        --idle-deadline 1.5

发送端：
    python -m udp_file_session send --host 127.0.0.1 --port 9000 \
        --file ./data/file_a.bin
"""

from __future__ import annotations

import argparse
import threading

from .receiver import Receiver
from .sender import Uploader


def main() -> None:
    parser = argparse.ArgumentParser(description="UDP 会话式文件片段传输（环回演示）")
    sub = parser.add_subparsers(dest="role", required=True)

    r = sub.add_parser("recv", help="启动接收端")
    r.add_argument("--host", default="127.0.0.1")
    r.add_argument("--port", type=int, default=9000)
    r.add_argument("--incoming", default="incoming")
    r.add_argument("--idle-deadline", type=float, default=1.5)
    r.add_argument("--sweep-interval", type=float, default=0.1)

    s = sub.add_parser("send", help="发送一个文件")
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=9000)
    s.add_argument("--file", required=True)
    s.add_argument("--chunk-size", type=int, default=1024)

    args = parser.parse_args()

    if args.role == "recv":
        rx = Receiver(
            host=args.host,
            port=args.port,
            incoming_dir=args.incoming,
            idle_deadline=args.idle_deadline,
            sweep_interval=args.sweep_interval,
        )
        print(f"接收端监听 {rx.address}，incoming={rx.incoming_dir}，闲置期限={args.idle_deadline}s")
        try:
            rx.serve()
        except KeyboardInterrupt:
            print("\n退出")
        finally:
            rx.close()
    else:
        up = Uploader((args.host, args.port), args.file, chunk_size=args.chunk_size)
        print(f"发送端本地端口 {up.local_port}")
        try:
            path, restarts = up.upload_full()
            print(f"完成：{path}（中途重新开始 {restarts} 次）")
        finally:
            up.close()


if __name__ == "__main__":
    main()
