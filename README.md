# Praktikum 4 — Streaming Processing + Real-Time Dashboard

> **Modul Praktikum Big Data Technology**  
> Author: Achmad Fauzil 'Adhim | SRN. 230104040222
> Program Studi Teknologi Informasi — UIN Antasari  
> Lecturer: Muhayat, M.IT | Tahun: 2026

---

## Deskripsi

Praktikum ini membangun sebuah **end-to-end real-time streaming analytics pipeline** menggunakan Apache Spark Structured Streaming dan Streamlit Dashboard. Pipeline ini mensimulasikan sistem monitoring transaksi e-commerce secara real-time, mulai dari pembuatan event transaksi hingga visualisasi dashboard interaktif.

---

## Tujuan Praktikum

1. Memahami konsep **stream processing** dalam sistem Big Data
2. Mensimulasikan event streaming menggunakan file incremental
3. Mengimplementasikan **Spark Structured Streaming** untuk memproses data real-time
4. Menyimpan hasil streaming ke **Serving Layer** (Parquet Data Lake)
5. Membangun **dashboard analitik real-time** menggunakan Streamlit
6. Mengintegrasikan pipeline: Streaming → Analytics → Visualization

---

## Tech Stack

| Komponen | Teknologi |
|---|---|
| Programming Language | Python |
| Development Environment | Linux Server (WSL) |
| Code Editor | VS Code (Remote WSL) |
| Stream Processing Engine | Apache Spark (PySpark) |
| Data Storage | Parquet Data Lake |
| Real-Time Visualization | Streamlit |
| CLI | Bash |

---

## Arsitektur Pipeline

```
Transaction Generator
        │
        ▼
  stream_data/
  (JSON events)
        │
        ▼
Spark Structured Streaming
        │
        ▼
  Parquet Data Lake
  data/serving/stream
        │
        ▼
Real-Time Dashboard
    (Streamlit)
```

---

## Struktur Project

```
BIGDATA-PROJECT/
│
├── stream_data/                  # Folder input JSON events
│
├── data/
│   └── serving/
│       └── stream/               # Output Parquet dari Spark Streaming
│
├── scripts/
│   ├── transaction_generator.py  # Simulator event transaksi
│   └── streaming_layer.py        # Spark Structured Streaming script
│
├── dashboard/
│   └── dashboard_streamlit.py    # Real-Time Dashboard
│
├── logs/                         # Checkpoint & log Spark
│
└── README.md
```

---

## Instalasi

### 1. Aktifkan Virtual Environment

```bash
source venv/bin/activate
```

### 2. Install Dependency

```bash
pip install streamlit pandas pyarrow
```

---

## Cara Menjalankan

Pipeline dijalankan menggunakan **3 terminal secara bersamaan**.

### Terminal 1 — Spark Streaming

```bash
spark-submit scripts/streaming_layer.py
```

### Terminal 2 — Transaction Generator

```bash
python3 scripts/transaction_generator.py
```

### Terminal 3 — Dashboard

```bash
python -m streamlit run dashboard/dashboard_streamlit.py
```

### Membuka Dashboard

Buka browser dan akses:

```
http://localhost:8501
```

---

## Penjelasan Script

### `scripts/transaction_generator.py`

Script ini mensimulasikan event transaksi e-commerce. Setiap **3 detik** akan menghasilkan satu file JSON baru ke folder `stream_data/`.

Contoh output event:
```json
{
  "user_id": 142,
  "product": "Laptop",
  "price": 1350,
  "city": "Jakarta",
  "timestamp": "2026-03-12 03:20:48"
}
```

Data yang di-generate:
- **Products**: Laptop, Mouse, Keyboard, Monitor, Headset, Webcam
- **Cities**: Jakarta, Bandung, Surabaya, Medan, Yogyakarta
- **User ID**: random antara 100–200
- **Price**: random antara 50–2000

---

### `scripts/streaming_layer.py`

Script PySpark yang membaca file JSON dari `stream_data/` secara streaming dan menyimpan hasilnya ke `data/serving/stream/` dalam format Parquet.

Konfigurasi streaming:
- **Format input**: JSON
- **maxFilesPerTrigger**: 1 (membaca 1 file per batch)
- **Output mode**: append
- **Format output**: Parquet
- **Trigger interval**: 5 detik
- **Checkpoint**: `logs/stream_checkpoint`

---

### `dashboard/dashboard_streamlit.py`

Dashboard Streamlit yang membaca data Parquet dari `data/serving/stream/` dan menampilkan analitik secara real-time. Dashboard akan auto-refresh setiap **5 detik**.

Fitur dashboard:
| Komponen | Deskripsi |
|---|---|
| **Key Metrics** | Total Transactions, Total Revenue, Avg Transaction, Cities |
| **Revenue by City** | Bar chart pendapatan per kota |
| **Top Products** | Bar chart produk terlaris |
| **Revenue Trend** | Line chart tren pendapatan per waktu (resample 10s) |
| **Live Transactions** | Tabel 30 transaksi terbaru |

---

## Checklist Validasi

| No | Validasi | Status |
|---|---|---|
| 1 | Folder `stream_data` dibuat | ✅ |
| 2 | Generator menghasilkan transaksi | ✅ |
| 3 | Spark streaming berjalan | ✅ |
| 4 | File parquet muncul di `data/serving/stream` | ✅ |
| 5 | Dashboard menampilkan grafik | ✅ |

---

## Menghentikan Pipeline

Setelah selesai, hentikan semua proses dengan menekan **`Ctrl + C`** pada masing-masing terminal.

> ⚠️ **Penting:** Jika pipeline tidak dihentikan, `transaction_generator` akan terus membuat file baru, Spark akan terus memproses, dan dashboard akan terus update — sehingga dapat membebani sistem.

---

## Konsep Utama

### Event Streaming
Proses pengiriman data secara kontinu saat event terjadi. Contoh: transaksi pembelian, login user, data sensor.

### Spark Structured Streaming
Memungkinkan pemrosesan data streaming menggunakan API DataFrame. Keunggulan: scalable, fault tolerant, integrasi dengan Spark SQL.

### Data Lake (Parquet)
Format columnar storage yang efisien untuk Big Data — ukuran file kecil dan cepat untuk analytics.

---