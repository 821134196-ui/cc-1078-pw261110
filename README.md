# UDP 会话式文件片段传输（环回演示）

在 `127.0.0.1` 上实现一对 UDP 文件片段发送端 / 接收端。**传输身份由双方在
HELLO 握手中建立的会话（`session_id` + `token`）决定，与客户端的 UDP 端口
无关**——端口变化不代表新文件，复用旧端口也不代表能接管别人的传输。

只依赖 Python 3.11 标准库。

## 运行

```bash
# 一键演示三个场景（自动起接收端、打印每一步的临时文件状态）
python3 -m udp_file_session.demo

# 或手动分两个终端
python3 -m udp_file_session recv --port 9000 --incoming ./incoming --idle-deadline 1.5
python3 -m udp_file_session send --port 9000 --file ./data/file_a.bin
```

## 协议

一帧 = 4 字节大端长度前缀 + JSON 载荷；DATA 的分片内容 base64 编码。

| 方向 | 消息 | 含义 |
| --- | --- | --- |
| C→S | `HELLO` | 文件名、总分片数、文件大小、分片大小、sha256；请求新会话 |
| S→C | `HELLO_ACK` | 返回 `sid`、`token`、临时文件名 |
| C→S | `DATA(sid,token,seq,d)` | 一个分片，按 `seq * chunk_size` 写入，允许乱序 |
| S→C | `ACK(seq,next)` | 确认；`next` 是从 0 起第一个仍缺失的序号 |
| C→S | `FIN(sha256)` | 全部分片发完，请求校验落盘 |
| S→C | `DONE` / `ERROR` | 落盘成功，或带错误码的拒绝 |

错误码：

| code | 含义 | 客户端动作 |
| --- | --- | --- |
| `BAD_SESSION` | sid 完全陌生 | 重新 HELLO |
| `BAD_TOKEN` | 会话存在但令牌不对（端口复用者） | 用自己的 HELLO 新建会话 |
| `STALE` | 会话曾存在但闲置过期，临时文件已删 | 重新 HELLO，整个文件重发 |
| `INCOMPLETE` | FIN 过早，分片不全；**会话和 .part 仍有效** | 从 `next` 续传，无需重开 |
| `HASH_MISMATCH` | 重组后 sha256 不符 | 重新 HELLO 重发 |

## 三个演示场景与每一步的临时文件状态

接收端把未完成的数据写在 `incoming/<文件名>.<sid前8位>.part`（HELLO 时按
完整大小预分配），DONE 时 `os.replace` 原子改名为正式文件。

### 场景 A：同一客户端换端口继续发

1. HELLO 建立会话，从端口 P1 发 `seq=0` → 出现一个 `.part`；
2. 客户端 `rebind()` 换到端口 P2，**sid/token 不变**，继续发 `seq=1、2`；
3. 接收端按 sid 找到同一个会话，分片写进**同一个 .part**，FIN 后改名为正式文件。

临时文件状态：`.part` 始终只有一个，端口变化前后不变；完成后 `.part` 消失、
正式文件出现。

### 场景 B：另一客户端恰好复用旧端口

1. 客户端 B 在端口 P 上建会话、发 `seq=0` 后换到新端口，P 被释放；
2. 无关客户端 X 强制 `bind` 到同一个端口 P，拿 B 的 sid 配合**错误 token**
   发 DATA → 接收端回 `BAD_TOKEN` 并拒绝，B 的 `.part` 原样保留；
3. X 用自己的 HELLO 建立**独立新会话**（仍用端口 P）→ 正常传完自己的文件；
4. B 从新端口凭原 sid/token 续传 → 正常完成。

临时文件状态：被拒的冒用请求**不产生任何文件变化**；两个会话各自一个
`.part`，互不覆盖；各自 DONE 后分别改名。另附一个陌生 sid 探测，收到
`BAD_SESSION`。

### 场景 C：闲置超期后发来旧序号

1. 客户端 C 建会话、发 `seq=0` 后静默；
2. 超过 `idle_deadline`（演示取 1.5s），清扫线程关闭会话并**删除 .part**，
   同时为 sid 立墓碑；
3. C 再发旧序号 `seq=1` → 命中墓碑，回 `STALE`，明确告知“临时文件已删除，
   请从 HELLO 重新开始”，**不产生新临时文件**；
4. C 重新 HELLO 拿到新 sid/token 和新 `.part`，整个文件重发、校验、落盘。

## 接收端如何区分“可恢复”与“必须重开”

* 会话仍存活（任何 `last_seen` 在期限内的 DATA/FIN）：
  换端口、重复分片、乱序分片、过早 FIN 都可恢复——续传缺失序号即可，
  `.part` 保留；
* 会话已过期或身份不对（`STALE` / `BAD_SESSION` / `BAD_TOKEN` /
  `HASH_MISMATCH`）：旧状态不可用，客户端必须重新 HELLO。发送端
  `upload_full()` 会自动处理这类重启并重发整个文件。

## 代码结构

```
udp_file_session/
├── protocol.py    # 帧编解码、消息类型、错误码、异常
├── receiver.py    # 会话表、分片落盘、闲置清扫、墓碑
├── sender.py      # HELLO/DATA/FIN、超时重传、换端口、自动重启
├── demo.py        # 三场景可复现演示 + 每步目录快照 + sha256 校验
└── __main__.py    # recv / send 命令行
```
