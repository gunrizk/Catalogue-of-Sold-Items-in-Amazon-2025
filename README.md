# 🚀 Creating Catalogue of Sold Items in Amazon 2025 
# ETL Using Apache Spark, Automated Data Pipeline, and Quality Validation

## 📌 Project Overview

Proyek ini membangun **Automated End-to-End Data Engineering Pipeline** untuk mengolah dataset penjualan *e-commerce* (**Amazon Sales 2025**). Alur kerja ini mengintegrasikan pemrosesan data terdistribusi menggunakan **Apache Spark (PySpark)**, orkestrasi penjadwalan otomatis dengan **Apache Airflow**, validasi kualitas data menggunakan **Great Expectations (GX)**, serta penyimpanan data bersih berbasis dokumen ke **MongoDB Atlas** yang berjalan di dalam lingkungan kontainer **Docker**.

## 🎯 Business & Engineering Objectives

* **Automasi Pipeline ETL:** Menghilangkan proses manual dengan membangun skrip modular (`extract`, `transform`, `load`) yang dijadwalkan secara otomatis setiap minggu menggunakan Apache Airflow.

* **Penjaminan Kualitas Data (Data Quality Gate):** Menerapkan *automated data validation* dengan Great Expectations (7 aturan ekspektasi berbeda) sebelum data disajikan untuk analisis atau *downstream applications*.

* **Skalabilitas Pemrosesan & Penyimpanan NoSQL:** Memanfaatkan PySpark untuk transformasi data berskala besar dan menyimpannya ke dalam database NoSQL (MongoDB) yang fleksibel.

## 🏗️ Data Pipeline Architecture

```
+-----------------------+       +-----------------------+       +-----------------------+
|   Raw CSV Dataset     |       |    Apache Airflow     |       |     MongoDB Atlas     |
| (Amazon Sales 2025)   | ----> |  (Docker Orchestrator)| ----> |   (NoSQL Collection)  |
+-----------------------+       +-----------+-----------+       +-----------------------+
                                            |
                    +-----------------------+-----------------------+
                    |                       |                       |
                    v                       v                       v
          +-------------------+   +-------------------+   +-------------------+
          |   Task 1: Extract |   | Task 2: Transform |   |   Task 3: Load    |
          |    (PySpark)      |   |    (PySpark)      |   |    (PyMongo)      |
          +-------------------+   +---------+---------+   +-------------------+
                                            |
                                            v
                                  +-------------------+
                                  | Great Expectations|
                                  | (Data Validation) |
                                  +-------------------+

```

### Workflow Orchestration (Apache Airflow)

* **DAG ID:** `P2M3_Guntur_Rizkiyana_DAG`

* **Schedule Interval:** Setiap hari Sabtu pukul `09:10 AM` hingga `09:30 AM` dengan interval setiap 10 menit (`10-30/10 9 * * 6`), dimulai sejak `01 November 2024`.

* **Task Dependencies:** `extract_task` $\rightarrow$ `transform_task` $\rightarrow$ `load_task`

## ⚙️ Pipeline Stages & Implementation

### 1. Exploratory Data Analysis (`P2M3_Guntur_Rizkiyana._EDA_NB.ipynb`)

* Menganalisis struktur kolom dataset **Amazon Sales 2025** (memastikan keseimbangan kolom kategorikal dan numerikal serta standar penamaan kolom).

* Mengidentifikasi kebutuhan pembersihan data (*handling missing values*, standardisasi tipe data, penghapusan duplikasi, dan pembuatan *composite unique identifier* untuk kebutuhan integritas data).

### 2. Data Quality Validation (`P2M3_Guntur_Rizkiyana_GX.ipynb`)

Validasi otomatis menggunakan **Great Expectations** (`expectation-amazon-dataset-1`) pada dataset hasil pembersihan (`amazon_sales_2025_clean.csv`) dengan 7 aturan ekspektasi yang seluruhnya tervalidasi sukses (`success: true`), mencakup:

* **Uniqueness Check:** `expect_column_values_to_be_unique` (memvalidasi keunikan ID transaksi/kombinasi kolom unik).

* **Range Check:** `expect_column_values_to_be_between` (memastikan nilai numerik seperti harga/kuantitas berada dalam rentang wajar).

* **Categorical Set Check:** `expect_column_values_to_be_in_set` (memvalidasi konsistensi nilai pada kolom kategori/status).

* **Schema & Type Check:** `expect_column_values_to_be_in_type_list` (memastikan tipe data sesuai dengan skema target).

* **3 Custom Expectations Tambahan:** Ekspektasi lanjutan di luar modul dasar untuk menjamin kelengkapan dan validitas format data secara menyeluruh.

### 3. Modular ETL Scripts (PySpark & PyMongo)

* **Extract (`P2M3_Guntur_Rizkiyana_extract.py` / `workspace/scripts/extract.py`):** Membaca data mentah (`P2M3_Guntur_Rizkiyana_data_raw.csv`) ke dalam PySpark DataFrame dengan inferensi skema.

* **Transform (`P2M3_Guntur_Rizkiyana_transform.py` / `workspace/scripts/transform.py`):** Menjalankan rangkaian *data cleaning* dan transformasi menggunakan PySpark berdasarkan temuan tahap EDA, lalu menghasilkan dataset siap muat (`P2M3_Guntur_Rizkiyana_data_clean.csv`).

* **Load (`P2M3_Guntur_Rizkiyana_load.py` / `workspace/scripts/load.py`):** Mengonversi hasil transformasi PySpark dan memuatnya ke dalam koleksi database **MongoDB Atlas** menggunakan `pymongo`.

## 🛠️ Tech Stack

* **Language:** Python 3.13

* **Big Data Processing:** Apache Spark (PySpark)

* **Workflow Orchestration:** Apache Airflow

* **Data Quality & Validation:** Great Expectations (GX)

* **NoSQL Database:** MongoDB Atlas (`pymongo`)

* **Containerization:** Docker & Docker Compose

## 📂 Repository Structure

```
phase2-P2-M3-gunrizk/
├── gx/                                       # Great Expectations configuration, expectations & data docs
├── workspace/
│   ├── dags/
│   │   └── P2M3_Guntur_Rizkiyana_DAG.py      # Airflow DAG definition inside container workspace
│   ├── data/
│   │   └── amazon_sales_data_2025/           # Raw & cleaned Amazon Sales 2025 datasets
│   ├── notebooks/                            # Working notebooks for EDA & Great Expectations
│   └── scripts/                              # Modular ETL scripts (extract.py, transform.py, load.py)
├── docker-compose.yml                        # Docker services setup (Airflow, Spark, etc.)
├── Dockerfile                                # Custom Docker image configuration
├── entrypoint.sh                             # Container initialization script
├── requirements.txt                          # Python dependencies
├── P2M3_Guntur_Rizkiyana._EDA_NB.ipynb       # Exploratory Data Analysis notebook
├── P2M3_Guntur_Rizkiyana_GX.ipynb            # Great Expectations validation notebook
├── P2M3_Guntur_Rizkiyana_DAG.py              # Main Airflow DAG script
├── P2M3_Guntur_Rizkiyana_extract.py          # PySpark extraction script
├── P2M3_Guntur_Rizkiyana_transform.py        # PySpark transformation script
├── P2M3_Guntur_Rizkiyana_load.py             # MongoDB loading script
├── P2M3_Guntur_Rizkiyana_data_raw.csv        # Raw dataset
├── P2M3_Guntur_Rizkiyana_data_clean.csv      # Cleaned dataset
├── P2M3_Guntur_Rizkiyana_DAG_graph.jpg       # Evidence of successful Airflow DAG execution
├── P2M3_Guntur_Rizkiyana_GX_SS.jpg           # Evidence of Great Expectations validation results
├── P2M3_Guntur_Rizkiyana_screenshot_mongo.jpg# Evidence of data loaded into MongoDB Atlas
└── README.md                                 # Project documentation

```

## 🚀 How to Run Locally

1. **Konfigurasi Environment Variables:**
   Salin file `.env.example` menjadi `.env` (baik di direktori utama maupun di dalam folder `workspace/`), lalu sesuaikan kredensial koneksi MongoDB Atlas dan Airflow Anda:

   ```
   AIRFLOW_UID=50000
   MONGO_URI=mongodb+srv://your_username:your_password@cluster.mongodb.net/
   MONGO_DB=your_database_name
   MONGO_COLLECTION=amazon_sales_2025
   
   ```

2. **Jalankan Layanan dengan Docker Compose:**
   Bangun dan jalankan kontainer Apache Airflow dan Spark:

   ```
   docker-compose up -d --build
   
   ```

3. **Akses Airflow Web UI & Jalankan DAG:**

   * Buka browser dan akses `http://localhost:8080`.

   * Aktifkan (*unpause*) DAG **`P2M3_Guntur_Rizkiyana_DAG`** dan picu (*Trigger DAG*) secara manual atau tunggu sesuai jadwal yang telah dikonfigurasi.

4. **Verifikasi Hasil:**

   * **Airflow Graph:** Pastikan seluruh task (`Extract`, `Transform`, `Load`) berstatus `success` (lihat referensi pada `P2M3_Guntur_Rizkiyana_DAG_graph.jpg`).

   * **Great Expectations:** Jalankan `P2M3_Guntur_Rizkiyana_GX.ipynb` untuk meninjau laporan *Data Docs* validasi data.

   * **MongoDB Atlas:** Periksa koleksi tujuan di MongoDB Atlas untuk memastikan seluruh dokumen hasil transformasi telah tersimpan (lihat referensi pada `P2M3_Guntur_Rizkiyana_screenshot_mongo.jpg`).

## 👤 Author

**Guntur Rizkiyana Muhammad**  
**Hacktiv8 Graduate - CODA RMT 023**

*Aspiring Data Analyst & Data Engineer Enthusiast | Python • SQL • Machine Learning • Data Visualization*  
* 🔗 LinkedIn: [Guntur Rizkiyana Muhammad](https://linkedin.com)
* 💻 GitHub: [gunrizk](https://github.com/gunrizk?tab=repositories)
* 📧 Email: gunturrizkiyana@gmail.com