# Monitoring FastAPI dan Model Machine Failure

Panduan ini menambahkan Prometheus dan Grafana untuk memantau API pada
`serving/app.py`, proses/host, jumlah request, latency, dan perubahan distribusi
fitur input (*feature drift*).

## Arsitektur

```text
Client
  └── FastAPI :8000 (/predict, /predict/batch, /metrics)
        ├── prometheus-client: request, latency, prediction, PSI, process metrics
        └── Prometheus :9090
              ├── scrape FastAPI /metrics
              ├── scrape Node Exporter :9100 (CPU/RAM host Linux)
              └── Grafana :3000 (dashboard terprovisi)
```

FastAPI tetap dijalankan oleh PM2 seperti sebelumnya. Prometheus, Node Exporter,
dan Grafana dijalankan sebagai container Docker Compose terpisah.

> Metrik ini mengamati `serving/app.py`. Jika menjalankan `mlflow models serve`
> sebagai proses terpisah, request langsung ke proses MLflow tidak melewati
> middleware, feature engineering, threshold, atau counter prediksi di FastAPI.

## 1. Siapkan profil referensi drift

Buat distribusi referensi dari data yang mewakili data training model:

```bash
python -m monitoring.build_reference_profile \
  --csv data/ai4i2020.csv \
  --output monitoring/reference_profile.json
```

Kolom `Machine failure` **tidak digunakan** saat membangun profil. Script
menghitung sembilan fitur yang sama dengan serving API, termasuk `type_enc`,
`temp_diff_k`, `power_w`, dan `wear_torque`. CSV AI4I penuh adalah contoh awal;
untuk hasil yang paling relevan, gunakan data fitur training yang memang dipakai
untuk melatih champion yang sedang diserve. Simpan dan deploy profil tersebut
bersama versi aplikasi/model yang sesuai.

Install dependency aplikasi setelah memperbarui environment:

```bash
.venv/bin/pip install -r requirements.txt
```

## 2. Atur kredensial Grafana dan jalankan stack

Buat `monitoring/.env` secara lokal (jangan commit password):

```dotenv
GRAFANA_ADMIN_PASSWORD=ganti-dengan-password-kuat
```

Lalu jalankan:

```bash
docker compose --env-file monitoring/.env \
  -f monitoring/docker-compose.yml up -d
```

Stack ini menambahkan:

- **Prometheus** untuk scrape dan menyimpan time series selama 15 hari.
- **Node Exporter** untuk metrik CPU, memory, disk, dan host Linux.
- **Grafana** dengan datasource Prometheus dan dashboard yang otomatis diprovisi.

Port Grafana `3000` dan Prometheus `9090` hanya di-bind ke `127.0.0.1` pada host.
Untuk membuka UI dari komputer lain, gunakan SSH tunnel, misalnya:

```bash
ssh -L 3000:127.0.0.1:3000 -L 9090:127.0.0.1:9090 user@server
```

Buka `http://127.0.0.1:3000` lalu login dengan username `admin` dan password dari
`monitoring/.env`. Target scrape dapat dilihat di
`http://127.0.0.1:9090/targets`.

`host.docker.internal:8000` adalah target API dari container Prometheus.
Compose menambahkan pemetaan `host-gateway` yang diperlukan pada Linux. Pastikan
FastAPI listen pada `0.0.0.0:8000`; jangan membuka endpoint `/metrics` ke internet
publik. Batasi akses port API dengan firewall atau reverse proxy.

Node Exporter pada konfigurasi ini ditujukan untuk VPS Linux. Di macOS, exporter
yang berjalan di Docker umumnya mengukur VM Docker, bukan seluruh host macOS.

## 3. Restart FastAPI dengan metrik

Entry point PM2 sudah menggunakan `serving.app:app` dari root repository.
Setelah dependency dan profil drift siap:

```bash
pm2 startOrReload ecosystem.config.js --update-env
curl http://127.0.0.1:8000/health
curl http://127.0.0.1:8000/metrics
```

`/metrics` memakai format Prometheus. Endpoint tersebut mengecualikan dirinya
dari hitungan request agar scrape tidak menambah traffic API yang sedang diukur.

### Metrik utama

| Metrik | Arti |
|---|---|
| `mfp_http_requests_total` | Jumlah request selesai, dikelompokkan menurut method, endpoint, dan status HTTP |
| `mfp_http_request_duration_seconds` | Histogram latency request; gunakan untuk p50/p95 |
| `mfp_http_requests_in_progress` | Request yang sedang diproses |
| `mfp_predictions_total` | Prediksi sukses menurut kelas dan versi model |
| `process_cpu_seconds_total` | CPU time kumulatif proses Python API |
| `process_resident_memory_bytes` | RSS/memory proses API |
| `node_cpu_seconds_total`, `node_memory_*` | CPU dan memory host Linux dari Node Exporter |
| `mfp_feature_psi` | PSI terbaru per fitur dibandingkan distribusi referensi |
| `mfp_feature_drift_detected` | Bernilai 1 jika PSI fitur melewati threshold |
| `mfp_drift_ready` | Bernilai 1 setelah window memiliki cukup sampel |

Dashboard **Machine Failure API** tersedia otomatis di folder **Machine
Failure** Grafana. Alert rules untuk API down, p95 latency, dan feature drift
tersedia di Prometheus; notifikasi alert memerlukan Alertmanager dan konfigurasi
receiver tambahan.

## 4. Feature drift dan ground truth

Drift yang dipasang di sini adalah **input/covariate drift**: PSI membandingkan
distribusi nilai fitur yang masuk dengan profil referensi. Ini **tidak
memerlukan ground truth** karena hanya mengamati input. Default-nya PSI dihitung
setelah minimal 100 baris prediksi, memakai rolling window maksimum 500 baris,
dan drift ditandai saat PSI `>= 0.2`.

Atur opsi lewat environment FastAPI jika perlu:

```dotenv
MFP_DRIFT_PROFILE=/path/to/reference_profile.json
MFP_DRIFT_WINDOW_SIZE=500
MFP_DRIFT_MIN_SAMPLES=100
MFP_DRIFT_PSI_THRESHOLD=0.2
```

Tanpa label aktual, kita **tidak bisa** menyimpulkan apakah model makin sering
salah, menghitung precision/recall terbaru, atau memastikan *concept drift*
—hubungan antara fitur dan hasil benar-benar berubah. Untuk itu, simpan
ground-truth aktual beserta ID dan waktu prediksi, lalu evaluasi setelah label
hasil mesin tersedia. Jangan memakai prediksi model sebagai pengganti label
aktual.

Window drift disimpan di memori proses: sampel mentah tidak ditulis ke Prometheus
atau disk, tetapi window akan kosong setelah restart. Konfigurasi PM2 default
menggunakan satu worker. Jika menjalankan beberapa worker/replica, setiap proses
akan memiliki window lokal sendiri; agregasi drift belum menjadi satu window
global dan perlu backend/shared aggregation tersendiri.

## 5. Operasi

```bash
# Status container
docker compose --env-file monitoring/.env \
  -f monitoring/docker-compose.yml ps

# Log layanan monitoring
docker compose --env-file monitoring/.env \
  -f monitoring/docker-compose.yml logs -f prometheus grafana node-exporter

# Hentikan container (data Prometheus/Grafana tetap ada di named volumes)
docker compose --env-file monitoring/.env \
  -f monitoring/docker-compose.yml down
```

Dashboard dan konfigurasi Prometheus berada di folder `monitoring/`. Data
time-series dan konfigurasi Grafana persisten dalam named volumes Docker.
