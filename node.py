import json
import os
import random
import socket
import sys
import threading
import time
import xmlrpc.client
from xmlrpc.server import SimpleXMLRPCServer

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")

NODES = [
    {"id": "node1", "branch": "Selatan", "host": "192.168.5.47", "port": 5041},
    {"id": "node2", "branch": "Barat",   "host": "192.168.5.59", "port": 5042},
    {"id": "node3", "branch": "Timur",   "host": "192.168.5.31", "port": 5043},
]

INITIAL_STOCK = {
    "BarangA": 50,
    "BarangB": 30,
    "BarangC": 20,
}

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
    """Transport XML-RPC dengan batas waktu per koneksi tanpa mengubah global socket timeout."""

    def __init__(self, timeout=0.6):
        super().__init__()
        self._timeout = timeout

    def make_connection(self, host):
        conn = super().make_connection(host)
        conn.timeout = self._timeout
        return conn


class ThreadedXMLRPCServer(SimpleXMLRPCServer):
    """Server XML-RPC multi-thread berbasis threading agar forward RPC tidak deadlock."""

    allow_reuse_address = True

    def process_request(self, request, client_address):
        t = threading.Thread(
            target=self._handle_request_thread,
            args=(request, client_address),
            daemon=True,
        )
        t.start()

    def _handle_request_thread(self, request, client_address):
        try:
            self.finish_request(request, client_address)
        except Exception:
            self.handle_error(request, client_address)
        finally:
            self.shutdown_request(request)


class EventBus:
    """Internal pub-sub event bus berbasis threading (terinspirasi P21)."""

    def __init__(self):
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._queue = []
        self._handlers = {}

    def subscribe(self, event_name, handler):
        with self._lock:
            self._handlers.setdefault(event_name, []).append(handler)

    def publish(self, event_name, payload):
        with self._cond:
            self._queue.append((event_name, payload))
            self._cond.notify_all()

    def run_forever(self):
        while True:
            with self._cond:
                while not self._queue:
                    self._cond.wait()
                event_name, payload = self._queue.pop(0)
                handlers = list(self._handlers.get(event_name, []))
            for fn in handlers:
                try:
                    fn(payload)
                except Exception as err:
                    print(f"[EVENT-ERROR] {err}", flush=True)


def load_config():
    with open(CONFIG_PATH, "r", encoding="utf-8") as f:
        return json.load(f)


def resolve_node_id(raw_id, nodes):
    key = raw_id.strip()
    if key in nodes:
        return key
    mapped = NODE_ALIASES.get(key.lower())
    if mapped and mapped in nodes:
        return mapped
    raise ValueError(f"Node '{raw_id}' tidak ditemukan di config.json. Pilihan: {list(nodes.keys())}")


CONFIG = load_config()
NODES = CONFIG["nodes"]
INITIAL_STOCK = {k: int(v) for k, v in CONFIG["initial_stock"].items()}

raw_node_id = sys.argv[1] if len(sys.argv) >= 2 else (os.getenv("NODE_ID") or socket.gethostname())
try:
    NODE_ID = resolve_node_id(raw_node_id, NODES)
except ValueError as err:
    print(f"{err}\nPenggunaan: python3 node.py <node1|node2|node3>", flush=True)
    sys.exit(1)
NODE_CFG = NODES[NODE_ID]
BRANCH_NAME = NODE_CFG["branch"]
PORT = int(NODE_CFG["port"])

PEERS = {
    nid: f"http://{cfg['host']}:{cfg['port']}"
    for nid, cfg in NODES.items()
    if nid != NODE_ID
}
ALL_URLS = {
    nid: f"http://{cfg['host']}:{cfg['port']}"
    for nid, cfg in NODES.items()
}
QUORUM = (len(NODES) // 2) + 1

os.makedirs(DATA_DIR, exist_ok=True)
STATE_FILE = os.path.join(DATA_DIR, f"{NODE_ID}_state.json")
HISTORY_FILE = os.path.join(DATA_DIR, f"{NODE_ID}_history.jsonl")

STATE_LOCK = threading.Lock()
PROPOSE_LOCK = threading.Lock()
EVENT_BUS = EventBus()

state = {
    "term": 0,
    "role": "Follower",
    "voted_for": None,
    "leader_id": None,
    "log": [],
    "commit_index": 0,
    "last_applied": 0,
    "stock": dict(INITIAL_STOCK),
    "last_hb": time.time(),
}


def save_state():
    """Simpan state Raft & stok terbaru secara atomik ke file JSON lokal."""
    payload = {
        "node_id": NODE_ID,
        "branch": BRANCH_NAME,
        "term": state["term"],
        "voted_for": state["voted_for"],
        "commit_index": state["commit_index"],
        "last_applied": state["last_applied"],
        "log": state["log"],
        "stock": state["stock"],
    }
    tmp_path = STATE_FILE + ".tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp_path, STATE_FILE)


def append_history(record):
    """Catat riwayat transaksi ter-commit ke non-volatile log (JSONL, seperti P22)."""
    with open(HISTORY_FILE, "a", encoding="utf-8") as f:
        f.write(json.dumps(record) + "\n")
        f.flush()
        os.fsync(f.fileno())


def load_state():
    """Muat ulang state & stok dari file lokal saat node dijalankan."""
    if not os.path.exists(STATE_FILE):
        save_state()
        return
    with open(STATE_FILE, "r", encoding="utf-8") as f:
        saved = json.load(f)
    state["term"] = int(saved.get("term", 0))
    state["voted_for"] = saved.get("voted_for")
    state["log"] = saved.get("log", [])
    state["commit_index"] = int(saved.get("commit_index", 0))
    state["last_applied"] = int(saved.get("last_applied", 0))
    state["stock"] = {k: int(v) for k, v in saved.get("stock", INITIAL_STOCK).items()}
    state["last_hb"] = time.time()


def on_stock_updated(event):
    """Subscriber otomatis untuk event StockUpdated (tanpa input kasir)."""
    stock_str = ", ".join(f"{k}={v}" for k, v in event["stock"].items())
    print(
        f"\n[EVENT:StockUpdated] [{NODE_ID}/{BRANCH_NAME}] "
        f"Commit #{event['index']} (term={event['term']}, tx={event['tx_id']}): "
        f"Order {event['item']} -{event['qty']} (asal={event['source_branch']}) "
        f"-> Stok Terkini: {stock_str}",
        flush=True,
    )


def apply_committed_entries():
    """Terapkan entri log ter-commit ke stok lokal dan picu event StockUpdated."""
    applied_any = False
    while state["last_applied"] < state["commit_index"]:
        idx = state["last_applied"]  # 0-based index for next entry (1-based index = idx + 1)
        if idx >= len(state["log"]):
            break
        entry = state["log"][idx]
        item = entry["item"]
        qty = int(entry["qty"])
        if item in state["stock"]:
            state["stock"][item] = max(0, state["stock"][item] - qty)
        state["last_applied"] += 1
        applied_any = True

        snapshot = dict(state["stock"])
        record = {
            "index": state["last_applied"],
            "term": entry["term"],
            "tx_id": entry["tx_id"],
            "item": item,
            "qty": qty,
            "source_branch": entry["source_branch"],
            "stock_after": snapshot,
        }
        append_history(record)
        EVENT_BUS.publish(
            "StockUpdated",
            {
                "index": state["last_applied"],
                "term": entry["term"],
                "tx_id": entry["tx_id"],
                "item": item,
                "qty": qty,
                "source_branch": entry["source_branch"],
                "stock": snapshot,
            },
        )
    if applied_any:
        save_state()


def call_rpc(url, method, *args, timeout=0.6):
    try:
        proxy = xmlrpc.client.ServerProxy(
            url,
            allow_none=True,
            transport=TimeoutTransport(timeout=timeout),
        )
        return getattr(proxy, method)(*args)
    except Exception:
        return None


def _last_log_info():
    if not state["log"]:
        return 0, 0
    return len(state["log"]), int(state["log"][-1]["term"])


def request_vote(cand_term, cand_id, cand_last_index=0, cand_last_term=0):
    with STATE_LOCK:
        changed = False
        if cand_term > state["term"]:
            state["term"] = cand_term
            state["role"] = "Follower"
            state["voted_for"] = None
            state["leader_id"] = None
            changed = True

        my_last_index, my_last_term = _last_log_info()
        log_ok = (cand_last_term, cand_last_index) >= (my_last_term, my_last_index)

        if cand_term == state["term"] and state["voted_for"] in (None, cand_id) and log_ok:
            state["voted_for"] = cand_id
            state["last_hb"] = time.time()
            save_state()
            print(f"[{NODE_ID}] Memberi suara ke {cand_id} (term={cand_term})", flush=True)
            return True

        if changed:
            save_state()
        return False


def append_entries(leader_term, l_id, leader_log, leader_commit):
    with STATE_LOCK:
        if leader_term < state["term"]:
            return False

        changed = False
        if leader_term > state["term"]:
            state["term"] = leader_term
            state["voted_for"] = None
            changed = True

        if state["role"] != "Follower" or state["leader_id"] != l_id:
            print(f"[{NODE_ID}] Mengakui Leader {l_id} (term={leader_term})", flush=True)

        state["role"] = "Follower"
        state["leader_id"] = l_id
        state["last_hb"] = time.time()

        if len(leader_log) >= state["commit_index"] and state["log"] != leader_log:
            state["log"] = [dict(e) for e in leader_log]
            changed = True

        new_commit = min(int(leader_commit), len(state["log"]))
        if new_commit > state["commit_index"]:
            state["commit_index"] = new_commit
            changed = True

        if changed:
            save_state()

        apply_committed_entries()
        return True


def _find_tx_in_log(tx_id):
    for idx, entry in enumerate(state["log"], start=1):
        if entry["tx_id"] == tx_id:
            return idx, entry
    return None, None


def order_item(tx_id, item, qty, source_branch=None):
    """Tangani transaksi OrderItem dari kasir (forward ke Leader jika Follower)."""
    try:
        qty = int(qty)
    except (TypeError, ValueError):
        return {"ok": False, "status": "INVALID_INPUT", "message": "Jumlah harus bilangan bulat positif."}

    if qty <= 0:
        return {"ok": False, "status": "INVALID_INPUT", "message": "Jumlah pesanan harus > 0."}

    if source_branch is None:
        source_branch = BRANCH_NAME

    with STATE_LOCK:
        role = state["role"]
        leader_id = state["leader_id"]

    if role != "Leader":
        if leader_id and leader_id in ALL_URLS and leader_id != NODE_ID:
            print(
                f"[{NODE_ID}/{BRANCH_NAME}] [FORWARD] Meneruskan OrderItem "
                f"(tx={tx_id}, {item} x{qty}) ke Leader {leader_id}",
                flush=True,
            )
            res = call_rpc(
                ALL_URLS[leader_id],
                "order_item",
                tx_id,
                item,
                qty,
                source_branch,
                timeout=2.5,
            )
            if isinstance(res, dict):
                res.setdefault("forwarded_by", NODE_ID)
                return res
            return {
                "ok": False,
                "status": "LEADER_UNREACHABLE",
                "message": f"Leader {leader_id} tidak merespons. Pemilihan Leader baru sedang berlangsung.",
            }
        return {
            "ok": False,
            "status": "NO_LEADER",
            "message": f"{NODE_ID} berstatus {role} dan Leader belum terpilih.",
        }

    with PROPOSE_LOCK:
        with STATE_LOCK:
            if state["role"] != "Leader":
                return {
                    "ok": False,
                    "status": "NO_LEADER",
                    "message": f"{NODE_ID} bukan Leader lagi (role={state['role']}).",
                }

            existing_idx, _ = _find_tx_in_log(tx_id)
            if existing_idx is not None and existing_idx <= state["commit_index"]:
                return {
                    "ok": True,
                    "status": "COMMITTED",
                    "tx_id": tx_id,
                    "item": item,
                    "qty": qty,
                    "leader": NODE_ID,
                    "term": state["term"],
                    "commit_index": state["commit_index"],
                    "stock": dict(state["stock"]),
                    "message": "Transaksi sudah pernah di-commit (idempotent).",
                }

            if item not in state["stock"]:
                return {
                    "ok": False,
                    "status": "ITEM_NOT_FOUND",
                    "message": f"Barang '{item}' tidak tersedia. Pilihan: {list(state['stock'].keys())}",
                    "stock": dict(state["stock"]),
                }

            if state["stock"][item] < qty:
                return {
                    "ok": False,
                    "status": "INSUFFICIENT_STOCK",
                    "message": f"Stok {item} tidak cukup (tersisa {state['stock'][item]}, diminta {qty}).",
                    "stock": dict(state["stock"]),
                }

            proposed_term = state["term"]
            entry = {
                "index": len(state["log"]) + 1,
                "term": proposed_term,
                "tx_id": tx_id,
                "item": item,
                "qty": qty,
                "source_branch": source_branch,
            }
            state["log"].append(entry)
            save_state()

            log_snapshot = [dict(e) for e in state["log"]]
            commit_snapshot = state["commit_index"]

        # Replikasi log ke peers di luar STATE_LOCK
        acks = 1
        for peer_id, peer_url in PEERS.items():
            ok = call_rpc(
                peer_url,
                "append_entries",
                proposed_term,
                NODE_ID,
                log_snapshot,
                commit_snapshot,
                timeout=0.7,
            )
            if ok:
                acks += 1

        if acks < QUORUM:
            with STATE_LOCK:
                if state["log"] and state["log"][-1]["tx_id"] == tx_id and len(state["log"]) > state["commit_index"]:
                    state["log"].pop()
                    save_state()
                current_stock = dict(state["stock"])
            print(
                f"[{NODE_ID}/{BRANCH_NAME}] GAGAL KUORUM tx={tx_id} ({item} x{qty}) "
                f"suara={acks}/{len(NODES)} (kuorum={QUORUM})",
                flush=True,
            )
            return {
                "ok": False,
                "status": "FAILED_QUORUM",
                "acks": acks,
                "quorum": QUORUM,
                "leader": NODE_ID,
                "stock": current_stock,
                "message": f"Transaksi dibatalkan: hanya {acks}/{len(NODES)} node menyetujui (butuh minimal {QUORUM}).",
            }

        with STATE_LOCK:
            if state["role"] != "Leader" or state["term"] != proposed_term:
                return {
                    "ok": False,
                    "status": "LEADERSHIP_LOST",
                    "message": "Kepemimpinan berubah saat replikasi.",
                }
            state["commit_index"] = len(state["log"])
            save_state()
            apply_committed_entries()
            new_commit = state["commit_index"]
            committed_log = [dict(e) for e in state["log"]]
            current_stock = dict(state["stock"])

        # Sebarkan commit_index terbaru ke peers agar semua node langsung memicu StockUpdated
        for peer_url in PEERS.values():
            call_rpc(
                peer_url,
                "append_entries",
                proposed_term,
                NODE_ID,
                committed_log,
                new_commit,
                timeout=0.5,
            )

        print(
            f"[{NODE_ID}/{BRANCH_NAME}] COMMITTED tx={tx_id}: {item} x{qty} "
            f"(suara={acks}/{len(NODES)}, commit_index={new_commit})",
            flush=True,
        )
        return {
            "ok": True,
            "status": "COMMITTED",
            "tx_id": tx_id,
            "item": item,
            "qty": qty,
            "acks": acks,
            "total_nodes": len(NODES),
            "quorum": QUORUM,
            "leader": NODE_ID,
            "term": proposed_term,
            "commit_index": new_commit,
            "stock": current_stock,
        }


def status():
    with STATE_LOCK:
        return {
            "node": NODE_ID,
            "branch": BRANCH_NAME,
            "role": state["role"],
            "term": state["term"],
            "leader": state["leader_id"],
            "commit_index": state["commit_index"],
            "last_applied": state["last_applied"],
            "log_length": len(state["log"]),
            "stock": dict(state["stock"]),
            "log": list(state["log"]),
        }


def raft_loop():
    timeout = random.uniform(1.5, 2.5)
    while True:
        time.sleep(0.3)
        with STATE_LOCK:
            role = state["role"]
            term_now = state["term"]
            hb_age = time.time() - state["last_hb"]
            log_snapshot = [dict(e) for e in state["log"]]
            commit_snapshot = state["commit_index"]

        if role == "Leader":
            for peer_url in PEERS.values():
                call_rpc(
                    peer_url,
                    "append_entries",
                    term_now,
                    NODE_ID,
                    log_snapshot,
                    commit_snapshot,
                    timeout=0.5,
                )
        elif hb_age > timeout:
            timeout = random.uniform(1.5, 2.5)
            with STATE_LOCK:
                state["term"] += 1
                state["role"] = "Candidate"
                state["voted_for"] = NODE_ID
                state["leader_id"] = None
                state["last_hb"] = time.time()
                cand_term = state["term"]
                cand_last_index, cand_last_term = _last_log_info()
                save_state()

            print(f"[{NODE_ID}/{BRANCH_NAME}] Timeout -> Memulai pemilihan Leader (term={cand_term})", flush=True)
            votes = 1
            for peer_url in PEERS.values():
                granted = call_rpc(
                    peer_url,
                    "request_vote",
                    cand_term,
                    NODE_ID,
                    cand_last_index,
                    cand_last_term,
                    timeout=0.5,
                )
                if granted:
                    votes += 1

            with STATE_LOCK:
                if state["role"] == "Candidate" and state["term"] == cand_term:
                    if votes >= QUORUM:
                        state["role"] = "Leader"
                        state["leader_id"] = NODE_ID
                        log_snapshot = [dict(e) for e in state["log"]]
                        commit_snapshot = state["commit_index"]
                        print(
                            f"[{NODE_ID}/{BRANCH_NAME}] Menjadi LEADER "
                            f"(term={cand_term}, suara={votes}/{len(NODES)})",
                            flush=True,
                        )
                    else:
                        state["role"] = "Follower"
                        log_snapshot = None
                else:
                    log_snapshot = None

            if log_snapshot is not None:
                for peer_url in PEERS.values():
                    call_rpc(
                        peer_url,
                        "append_entries",
                        cand_term,
                        NODE_ID,
                        log_snapshot,
                        commit_snapshot,
                        timeout=0.5,
                    )


if __name__ == "__main__":
    load_state()
    EVENT_BUS.subscribe("StockUpdated", on_stock_updated)
    threading.Thread(target=EVENT_BUS.run_forever, daemon=True).start()
    threading.Thread(target=raft_loop, daemon=True).start()

    srv = ThreadedXMLRPCServer(("0.0.0.0", PORT), allow_none=True, logRequests=False)
    for fn in (request_vote, append_entries, order_item, status):
        srv.register_function(fn)

    print(
        f"[{NODE_ID}/{BRANCH_NAME}] Aktif di port {PORT} | Peers={list(PEERS.keys())} | "
        f"Kuorum={QUORUM}/{len(NODES)} | Stok Awal/Tersimpan={state['stock']} | "
        f"Term={state['term']}, CommitIndex={state['commit_index']}",
        flush=True,
    )
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        print(f"\n[{NODE_ID}/{BRANCH_NAME}] Dimatikan.", flush=True)
