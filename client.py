import os
import random
import socket
import sys
import time
import xmlrpc.client

NODES = [
    {"id": "node1", "branch": "Selatan", "host": "192.168.5.47", "port": 5041},
    {"id": "node2", "branch": "Barat",   "host": "192.168.5.59", "port": 5042},
    {"id": "node3", "branch": "Timur",   "host": "192.168.5.31", "port": 5043},
]

NODE_ALIASES = {
    "1": "node1",
    "2": "node2",
    "3": "node3",
    "node-1": "node1",
    "node-2": "node2",
    "node-3": "node3",
    "selatan": "node1",
    "barat": "node2",
    "timur": "node3",
}


class TimeoutTransport(xmlrpc.client.Transport):
    def __init__(self, timeout=4.0):
        super().__init__()
        self._timeout = timeout

    def make_connection(self, host):
        conn = super().make_connection(host)
        conn.timeout = self._timeout
        return conn


def resolve_node_id(raw_id, nodes):
    key = raw_id.strip()
    if key in nodes:
        return key
    mapped = NODE_ALIASES.get(key.lower())
    if mapped and mapped in nodes:
        return mapped
    return None


def get_proxy(nodes, node_id, timeout=4.0):
    cfg = nodes[node_id]
    url = f"http://{cfg['host']}:{cfg['port']}"
    return xmlrpc.client.ServerProxy(
        url,
        allow_none=True,
        transport=TimeoutTransport(timeout=timeout),
    )


def find_active_leader(nodes, exclude=None):
    """Cari node Leader yang aktif; jika belum ada Leader, kembalikan node hidup pertama."""
    fallback = None
    for nid in nodes:
        if nid == exclude:
            continue
        try:
            st = get_proxy(nodes, nid, timeout=1.5).status()
            if st.get("role") == "Leader":
                return nid, True
            leader_hint = st.get("leader")
            if leader_hint and leader_hint in nodes and leader_hint != exclude:
                try:
                    lst = get_proxy(nodes, leader_hint, timeout=1.5).status()
                    if lst.get("role") == "Leader":
                        return leader_hint, True
                except Exception:
                    pass
            if fallback is None:
                fallback = nid
        except Exception:
            continue
    return fallback, False


def send_order(nodes, target_node, item, qty):
    tx_id = f"TX-{int(time.time() * 1000)}-{random.randint(100, 999)}"
    source_branch = nodes[target_node]["branch"]

    for attempt in range(1, 5):
        try:
            proxy = get_proxy(nodes, target_node, timeout=5.0)
            res = proxy.order_item(tx_id, item, int(qty), source_branch)
        except Exception as err:
            print(f"[WARN] Gagal terhubung ke {target_node} ({nodes[target_node]['branch']}): {err}")
            new_node, is_leader = find_active_leader(nodes, exclude=target_node)
            if new_node:
                target_node = new_node
                if is_leader:
                    print(f"[FAILOVER] Otomatis beralih ke Leader {target_node} ({nodes[target_node]['branch']}).")
                else:
                    print(f"[INFO] Leader baru sedang dipilih, mencoba via {target_node}...")
                    time.sleep(1.2)
                continue
            if attempt < 4:
                print(f"[INFO] Belum ada node aktif yang merespons. Mencoba ulang ({attempt}/3)...")
                time.sleep(1.2)
                continue
            print("[ERROR] Semua node cabang tidak merespons.")
            return False, target_node

        status_code = res.get("status")
        if status_code in ("NO_LEADER", "LEADER_UNREACHABLE") and attempt < 4:
            print(f"[INFO] {res.get('message')} Mencoba ulang ({attempt}/3)...")
            new_node, is_leader = find_active_leader(nodes)
            if is_leader and new_node:
                target_node = new_node
                print(f"[FAILOVER] Otomatis beralih ke Leader {target_node} ({nodes[target_node]['branch']}).")
            else:
                time.sleep(1.2)
            continue

        if res.get("ok"):
            via = res.get("forwarded_by")
            route_info = f" (diteruskan oleh {via} -> Leader {res['leader']})" if via else f" (langsung ke Leader {res['leader']})"
            print(
                f"[SUKSES] {status_code}{route_info}\n"
                f"  TX ID   : {res.get('tx_id')}\n"
                f"  Barang  : {res.get('item')} x{res.get('qty')}\n"
                f"  Kuorum  : {res.get('acks', '-')}/{res.get('total_nodes', len(nodes))} (min {res.get('quorum', 2)})\n"
                f"  Stok    : {res.get('stock')}"
            )
            return True, target_node

        print(f"[GAGAL] {status_code}: {res.get('message')}")
        if "stock" in res:
            print(f"  Stok saat ini: {res['stock']}")
        return False, target_node

    return False, target_node


def show_status(nodes, target_node=None):
    targets = [target_node] if target_node else list(nodes.keys())
    for nid in targets:
        cfg = nodes[nid]
        try:
            st = get_proxy(nodes, nid, timeout=1.5).status()
            print(
                f"- {nid} ({cfg['branch']} @ {cfg['host']}:{cfg['port']}): "
                f"role={st['role']}, term={st['term']}, leader={st['leader']}, "
                f"commit={st['commit_index']}, stock={st['stock']}"
            )
        except Exception:
            print(f"- {nid} ({cfg['branch']} @ {cfg['host']}:{cfg['port']}): OFFLINE / TIDAK MERESPONS")


def print_help(nodes, current_node):
    cfg = nodes[current_node]
    print("\n=== APLIKASI KASIR (CMD) ===")
    print(f"Cabang aktif: {current_node} ({cfg['branch']} @ {cfg['host']}:{cfg['port']})")
    print("Perintah:")
    print("  OrderItem <nama_barang> <jumlah>  -> Kirim transaksi pemesanan barang")
    print("  status                            -> Lihat status semua cabang & stok terkini")
    print("  use <node1|node2|node3>           -> Ganti cabang tujuan pengiriman")
    print("  help                              -> Tampilkan bantuan")
    print("  exit                              -> Keluar")


def main():
    nodes = {n["id"]: n for n in NODES}
    host_node = resolve_node_id(socket.gethostname(), nodes)
    default_node = host_node if host_node else "node1"

    # Mode argumen baris perintah: python client.py [node] [OrderItem <item> <qty>]
    args = sys.argv[1:]
    if args:
        maybe_node = resolve_node_id(args[0], nodes)
        if maybe_node:
            default_node = maybe_node
            args = args[1:]

    if args:
        cmd = args[0].lower()
        if cmd == "orderitem" and len(args) == 3:
            ok, _ = send_order(nodes, default_node, args[1], args[2])
            sys.exit(0 if ok else 1)
        elif cmd == "status":
            show_status(nodes)
            sys.exit(0)
        else:
            print("Penggunaan CLI: python client.py [node1|node2|node3] OrderItem <barang> <jumlah>")
            sys.exit(1)

    current_node = default_node
    print_help(nodes, current_node)
    show_status(nodes)

    while True:
        try:
            line = input(f"\nkasir@{current_node}> ").strip()
        except (EOFError, KeyboardInterrupt):
            print("\nKeluar dari aplikasi kasir.")
            break

        if not line:
            continue

        parts = line.split()
        cmd = parts[0].lower()

        if cmd in ("exit", "quit"):
            print("Keluar dari aplikasi kasir.")
            break
        elif cmd == "help":
            print_help(nodes, current_node)
        elif cmd == "status":
            show_status(nodes)
        elif cmd == "use" and len(parts) == 2:
            resolved = resolve_node_id(parts[1], nodes)
            if resolved:
                current_node = resolved
                cfg = nodes[current_node]
                print(f"Cabang aktif diubah ke {current_node} ({cfg['branch']} @ {cfg['host']}:{cfg['port']})")
            else:
                print(f"Node '{parts[1]}' tidak dikenal. Pilihan: {list(nodes.keys())}")
        elif cmd == "orderitem" and len(parts) == 3:
            _, current_node = send_order(nodes, current_node, parts[1], parts[2])
        else:
            print("Perintah tidak valid. Ketik 'OrderItem <barang> <jumlah>', 'status', 'use <node>', atau 'help'.")


if __name__ == "__main__":
    main()
