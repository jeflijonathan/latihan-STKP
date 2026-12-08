# TUGAS 3 SEMESTER GASAL, TAHUN AKADEMIK 2026/2027

## Instruksi untuk AI Agent

Baca seluruh dokumen ini sebagai spesifikasi proyek. Bangun prototipe sesuai bagian **Deskripsi** dan **Soal**. Jika ada hal yang tidak tertulis, pilih opsi paling sederhana yang memenuhi persyaratan dan tuliskan asumsi tersebut di README. Jangan menambah fitur di luar spesifikasi.

---

## Metadata Mata Kuliah

| Field | Isi |
|---|---|
| Mata kuliah | Sistem Terdistribusi dan Komputasi Paralel (T) |
| Kode MK | SI0039 |
| Penguji | Iis Pradesan, S.Kom., M.T.I. |
| Waktu | 07:50-09:30 |
| Tanggal | 08-12-2026 |
| Semester | VII |
| SKS | 2 |
| Sifat ujian | Buka Buku |
| Kelas | SI7C |
| Ruang | B602 |

---

## I. Instruksi

- Satu kelompok terdiri dari **2 hingga 3 mahasiswa**.

## Deskripsi

Sebuah perusahaan ritel memiliki **3 cabang toko fisik**: Cabang Selatan, Cabang Barat, dan Cabang Timur. Ketiganya berbagi data stok barang utama yang sama dan melayani pemesanan pelanggan secara bersamaan (*real-time*).

**Tugas:** bangun **prototipe sistem informasi manajemen stok terdistribusi** di atas **3 laptop/komputer fisik berbeda** (mewakili 3 server cabang), menggunakan **komunikasi RPC** dan **algoritma konsensus Raft**.

### Topologi jaringan

Hubungkan 3 PC dalam satu jaringan yang sama:

| Node | Cabang | Alamat |
|---|---|---|
| Node-1 | Selatan | `192.168.5.47:5041` |
| Node-2 | Barat | `192.168.5.59:5042` |
| Node-3 | Timur | `192.168.5.31:5043` |

`<IP>` adalah alamat IP masing-masing PC di jaringan yang sama (jangan di-hardcode; baca dari file konfigurasi).

### Aplikasi Client (Kasir)

- Berbasis **CMD (command line)**.
- Berjalan di salah satu node.
- Fungsi: mengirim **transaksi pemesanan barang** (`OrderItem`) ke salah satu server cabang.

### Persistensi

- Setiap node **wajib** menyimpan **riwayat log** dan **data stok terakhir** ke file lokal (JSON atau SQLite).
- Tujuan: data tidak hilang saat aplikasi dimatikan.

---

## II. Soal

### 1. Konsensus Raft (Bobot 40%, SUB-CPMK-6, level C3)

- Dari 3 server cabang, sistem **otomatis memilih 1 Leader** (koordinator stok) dan **2 Follower** (cadangan).
- Jika kasir mengirim transaksi `OrderItem` ke cabang berstatus **Follower**, cabang tersebut harus **mengarahkan (redirect) atau meneruskan (forward)** transaksi ke **Leader**.
- Stok barang di database lokal **hanya boleh berkurang setelah transaksi disetujui minimal 2 dari 3 node** (mayoritas/quorum).

### 2. Event-Driven (Bobot 30%, SUB-CPMK-6, level C3)

- Setelah transaksi stok berhasil di-**commit** oleh Raft, **setiap node secara otomatis** memicu event internal, **tanpa menunggu perintah kasir lagi**.
- **Event `StockUpdated`**: memperbarui tampilan stok terkini.

### 3. Fault Tolerance (Bobot 30%, SUB-CPMK-6, level C3)

- Sistem harus **tetap bisa melayani transaksi** meskipun **1 laptop cabang dimatikan**.

### 4. Kolaborasi (SUB-CPMK-1, level AF5, bobot 33.33%)

- Tidak ada deskripsi teknis di soal. Ini penilaian afektif kerja kelompok, bukan fitur kode.

### 5. Komunikasi (SUB-CPMK-1, level AF5, bobot 22.22%)

- Tidak ada deskripsi teknis di soal. Ini penilaian afektif komunikasi, bukan fitur kode.

---

## Indikator Penilaian (Soal 1 sampai 3)

| No. | Sub CPMK | Bobot | Bobot % | Poin Tugas | Bobot Soal |
|---|---|---|---|---|---|
| 1 | SUB-CPMK-6 | 2.000 | 40 | 2.00 | 40.00% |
| 2 | SUB-CPMK-6 | 2.000 | 30 | 2.00 | 30.00% |
| 3 | SUB-CPMK-6 | 2.000 | 30 | 2.00 | 30.00% |

Rumus: `Bobot Soal = (Bobot % x bobot) / Poin TUGAS`

---

## Ringkasan Requirement (Checklist untuk Agent)

- [x] 3 node terpisah (3 PC fisik), port 5041, 5042, 5043, satu jaringan.
- [x] Komunikasi antar node menggunakan RPC (`xmlrpc.server` & `xmlrpc.client`).
- [x] Implementasi Raft: leader election otomatis (1 Leader, 2 Follower), log replication, commit berdasarkan mayoritas (minimal 2 dari 3).
- [x] Client kasir CMD (`client.py`) dengan perintah `OrderItem`, dapat dikirim ke node mana pun.
- [x] Follower me-redirect/forward `OrderItem` ke Leader.
- [x] Stok hanya berkurang setelah entri log ter-commit (disetujui >= 2 node).
- [x] Setelah commit, setiap node otomatis memicu event `StockUpdated` dan menampilkan stok terbaru (tanpa input kasir).
- [x] Persistensi per node: log Raft + stok terakhir di JSON (`data/<node>_state.json` & `data/<node>_history.jsonl`); dimuat ulang saat node restart.
- [x] Fault tolerance: jika 1 node mati, sistem tetap melayani transaksi (jika Leader mati, pemilihan Leader baru otomatis).
- [x] README: cara menjalankan, konfigurasi IP, asumsi.

---

## III. Implementasi Prototipe

### Struktur File

- `Dockerfile` — Image `python:3.12-slim` (mengikuti referensi `P20`–`P23`).
- `docker-compose.yaml` — Definisi 3 container (`node1`, `node2`, `node3`) pada `docker_network` dengan port `5041`, `5042`, `5043`.
- `config.json` — Konfigurasi IP/hostname, port (`5041`, `5042`, `5043`), nama cabang (`Selatan`, `Barat`, `Timur`), serta data stok awal barang.
- `node.py` — Server node cabang dengan konsensus Raft (`SimpleXMLRPCServer` + `ServerProxy`), forward `OrderItem` dari Follower ke Leader, event bus internal `StockUpdated`, serta persistensi lokal JSON/JSONL.
- `client.py` — Aplikasi client kasir berbasis CMD (`OrderItem`, `status`, `use`).
- `data/` — Direktori otomatis yang menyimpan `<node_id>_state.json` (term, log Raft, commit index, stok terakhir) dan `<node_id>_history.jsonl` (riwayat commit).

### Library yang Digunakan (Sesuai Referensi P20–P23)

Seluruh kode hanya menggunakan library standar Python yang terdapat pada folder referensi `P20`–`P23` (tanpa library eksternal tambahan):

- `json`, `os`, `sys` (pola persistensi WAL/JSON & CLI argumen dari P22)
- `random`, `socket`, `threading`, `time` (pola Raft loop, hostname, lock, dan scheduler dari P20 & P23)
- `xmlrpc.client` (`ServerProxy`, `Transport`) dan `xmlrpc.server` (`SimpleXMLRPCServer`) (komunikasi RPC dari P20–P23)

### Konfigurasi IP

1. **Menjalankan di 1 PC dengan Docker Compose (default)**:
   File `config.json` sudah dikonfigurasi menggunakan nama layanan Docker (`"node1"`, `"node2"`, `"node3"`):
   ```json
   {
     "nodes": {
       "node1": { "branch": "Selatan", "host": "node1", "port": 5041 },
       "node2": { "branch": "Barat",   "host": "node2", "port": 5042 },
       "node3": { "branch": "Timur",   "host": "node3", "port": 5043 }
     },
     "initial_stock": {
       "BarangA": 50,
       "BarangB": 30,
       "BarangC": 20
     }
   }
   ```

2. **Menjalankan di 3 Laptop/PC Berbeda (Docker di tiap PC)**:
   Edit `config.json` di ketiga PC dengan alamat IP LAN masing-masing PC pada jaringan yang sama (misal `192.168.1.11`, `192.168.1.12`, `192.168.1.13`), lalu pastikan firewall tiap PC mengizinkan port TCP `5041`, `5042`, dan `5043`.

### Cara Menjalankan (Docker Compose)

1. **Build dan nyalakan container**:
   - Jika di **1 PC**:
     ```bash
     docker compose up -d --build node1 node2 node3
     ```
   - Jika di **3 PC berbeda** (jalankan sesuai cabang masing-masing):
     - PC 1 (Selatan): `docker compose up -d --build node1`
     - PC 2 (Barat): `docker compose up -d --build node2`
     - PC 3 (Timur): `docker compose up -d --build node3`

2. **Jalankan server node di tiap container** (buka 3 terminal):
   - Terminal 1: `docker exec -it node1 python3 node.py node1`
   - Terminal 2: `docker exec -it node2 python3 node.py node2`
   - Terminal 3: `docker exec -it node3 python3 node.py node3`

   *(Argumen `node1`/`node2`/`node3` boleh dihilangkan di dalam container karena otomatis mendeteksi hostname container.)*
   Dalam ~2 detik, sistem otomatis memilih 1 `Leader` dan 2 `Follower`.

3. **Jalankan aplikasi client kasir (CMD)** dari salah satu container:
   - Mode interaktif:
     ```bash
     docker exec -it node1 python3 client.py node1
     ```
     Perintah di dalam aplikasi kasir:
     - `OrderItem BarangA 5` — mengirim transaksi pemesanan ke node tujuan (jika node tujuan berstatus `Follower`, transaksi otomatis di-forward ke `Leader`).
     - `status` — menampilkan peran (`Leader`/`Follower`), term, dan stok semua cabang.
     - `use node2` — memindahkan target pengiriman transaksi ke cabang lain.
     - `exit` — keluar dari aplikasi kasir.
   - Mode satu perintah langsung:
     ```bash
     docker exec -it node2 python3 client.py node2 OrderItem BarangA 5
     ```

4. **Menguji Event `StockUpdated`, Persistensi, & Fault Tolerance**:
   - Setiap kali transaksi di-commit oleh mayoritas (minimal 2 dari 3 node), terminal masing-masing node otomatis menampilkan `[EVENT:StockUpdated]` beserta stok terbaru tanpa input kasir.
   - Hentikan container atau proses `Leader` (`docker stop node2` atau `Ctrl+C`): dalam ~2 detik salah satu node tersisa otomatis terpilih sebagai `Leader` baru dan transaksi `OrderItem` tetap berjalan.
   - Jalankan ulang node yang dimatikan (`docker start node2` lalu `docker exec -it node2 python3 node.py`): node memuat ulang state dari `data/<node>_state.json` dan otomatis menyamakan log serta stok yang tertinggal dari `Leader`.

### Asumsi

1. **Daftar barang & stok awal**: Didefinisikan di `config.json` (`BarangA: 50`, `BarangB: 30`, `BarangC: 20`) karena soal tidak menetapkan daftar SKU spesifik.
2. **Forward vs Redirect**: Ketika kasir mengirim `OrderItem` ke `Follower`, node `Follower` meneruskan (*forward*) RPC `order_item` secara langsung ke `Leader` dan mengembalikan hasilnya ke client kasir.
3. **Pemilihan `EventBus` internal**: Event `StockUpdated` dijalankan melalui pub-sub internal berbasis `threading` di setiap node saat `commit_index` diterapkan, sesuai spesifikasi agar setiap node memicu event internal secara otomatis setelah commit.
4. **Identitas node**: Dapat diberikan via argumen CLI (`node1`, `node2`, `node3`) atau otomatis dari `hostname` container Docker (`socket.gethostname()`).

