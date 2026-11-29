#!/usr/bin/env python3
"""命令行试取中继的 UDP NTP 回包（仅用标准库，可在容器外直接运行）。

用法：python scripts/ntp_query.py [host] [port]
"""
import socket
import sys
import time

sys.path.insert(0, ".")
from app.ntp import (PACKET_SIZE, build_client_packet,  # noqa: E402
                     from_ntp, parse_packet)


def query(host: str, port: int, timeout: float = 2.0) -> int:
    t_wall = time.time()
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(timeout)
    try:
        sock.sendto(build_client_packet(t_wall), (host, port))
        data, _ = sock.recvfrom(2048)
        t4 = time.time()
    finally:
        sock.close()
    pkt = parse_packet(data)
    rtt = (t4 - t_wall) - (pkt.transmit - pkt.recv)
    print(f"服务器 {host}:{port} 回包：")
    print(f"  LI={pkt.li}（3=未同步告警） VN={pkt.vn} Mode={pkt.mode} "
          f"Stratum={pkt.stratum}（16=未同步）")
    print(f"  ReferenceID={pkt.ref_id!r}  Reference={pkt.ref_ts:.6f}")
    print(f"  Origin={pkt.origin:.6f}  Recv={pkt.recv:.6f}  Tx={pkt.transmit:.6f}")
    print(f"  本机实测 RTT={rtt * 1000:.3f} ms")
    print(f"  回包时间与本机钟差={(pkt.transmit - t4) * 1000:.3f} ms")
    print(f"  结论: {'已同步，可采用' if pkt.synced else '未同步，不得采用该时间'}")
    return 0 if pkt.synced else 2


if __name__ == "__main__":
    host = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1"
    port = int(sys.argv[2]) if len(sys.argv) > 2 else 11123
    try:
        sys.exit(query(host, port))
    except socket.timeout:
        print("中继 UDP 无应答（超时）")
        sys.exit(1)
