
# Klasterisasi Hotspot Kebakaran Indonesia per Kabupaten/Kota (ADM2)

**Proyek Akhir Mata Kuliah Analisis Big Data**

Proyek ini bertujuan mengelompokkan wilayah kabupaten/kota di Indonesia berdasarkan karakteristik hotspot kebakaran yang terdeteksi oleh satelit MODIS melalui NASA Fire Information for Resource Management System (FIRMS) periode 2002–2026.

Pengolahan data dilakukan melalui pipeline Big Data yang memanfaatkan HDFS untuk penyimpanan, PySpark untuk pemrosesan data dan K-Means, GeoPandas untuk pemetaan spasial, serta scikit-learn untuk DBSCAN, Hybrid, Ensemble, dan analisis stabilitas. Hasil pengolahan kemudian divisualisasikan menggunakan Tableau Public.

**Pertanyaan utama penelitian:**

1. Bagaimana karakteristik hotspot kebakaran berdasarkan intensitas, variasi antartahun, waktu deteksi, dan karakteristik sumber hotspot?
2. Tipe wilayah seperti apa yang terbentuk berdasarkan karakteristik tersebut?
3. Bagaimana perbedaan hasil klasterisasi antara data arsip saja (Skenario A) dan data arsip yang digabungkan dengan Near Real-Time (Skenario B)?

## Dashboard

Hasil klasterisasi dan visualisasi dapat diakses melalui Tableau Public:

**[Lihat Dashboard Klasterisasi Hotspot Kebakaran Indonesia](https://public.tableau.com/views/KlasterisasiHotspotKebakaranIndonesiav2/KlasterisasiHotspotKebakaranIndonesiaperKabupatenKotaMODIS20022026?:showVizHome=no)**

Dashboard berisi tiga visualisasi: peta klaster wilayah ADM2, jumlah wilayah per klaster, dan sebaran intensitas terhadap stabilitas hotspot per wilayah. Pilihan yang tersedia: Skenario, Metode, dan k (hanya muncul untuk K-Means dan Ensemble). Perbandingan metrik evaluasi antar-metode (Silhouette dan DBI) tidak ditampilkan di dashboard, tetapi dibahas pada laporan dan tersedia di `results/dashboard/method_metrics_min23.csv`.

## Sumber Data

Penelitian menggunakan tiga sumber data utama:

| Data | Penyedia | Nama Berkas |
|---|---|---|
| Hotspot MODIS C6.1 (Arsip) | [NASA FIRMS](https://firms.modaps.eosdis.nasa.gov/download/) | `fire_archive_M-C61_820870.csv` |
| Hotspot MODIS C6.1 (Near Real-Time) | [NASA FIRMS](https://firms.modaps.eosdis.nasa.gov/download/) | `fire_nrt_M-C61_820870.csv` |
| Batas administrasi ADM2 Indonesia | [geoBoundaries](https://www.geoboundaries.org/) | `indonesia_adm2.geojson` |

### Cara Memperoleh Data

Data diperoleh melalui pengunduhan manual, tanpa scraping maupun penggunaan API.

1. Buka halaman NASA FIRMS Download.
2. Pilih produk MODIS C6.1 dan area Indonesia.
3. Unduh data hotspot arsip dan Near Real-Time (NRT) dalam format CSV.
4. Unduh batas administrasi kabupaten/kota Indonesia dari geoBoundaries dalam format GeoJSON.
5. Simpan seluruh berkas pada direktori `data_raw/` dengan nama sesuai tabel di atas.

### Lisensi dan Ketentuan Penggunaan Data

- **NASA FIRMS:** NASA mendukung berbagi data secara penuh dan terbuka. Penggunaan dan penyebaran data FIRMS mengikuti [ketentuan sitasi, acknowledgment, dan disclaimer FIRMS](https://www.earthdata.nasa.gov/learn/find-data/near-real-time/firms). Acknowledgment: *We acknowledge the use of data and/or imagery from NASA's Fire Information for Resource Management System (FIRMS) (https://earthdata.nasa.gov/firms), part of NASA's Land, Atmosphere Near real-time Capability for Earth observations (LANCE) (https://earthdata.nasa.gov/lance) and NASA's Earth Science Data and Information System (ESDIS).*
- **geoBoundaries (gbOpen, IDN-ADM2-22746128):** berlisensi [CC BY 3.0 IGO](https://creativecommons.org/licenses/by/3.0/igo/). Sumber batas wilayah: BPS, World Food Programme, dan OCHA ROAP ([sumber lisensi](https://data.humdata.org/dataset/indonesia-administrative-boundary-polygons-lines-and-places-levels-0-4b)), tahun representasi 2020. Berkas GeoJSON hasil di repository ini merupakan turunan yang ditambahi atribut hasil analisis.

### Karakteristik Dataset

| Dataset | Jumlah Baris | Jumlah Kolom | Periode |
|---|---:|---:|---|
| Hotspot Arsip | 1.544.081 | 15 | 4 Juli 2002 – 31 Juli 2026 |
| Hotspot NRT | 102.494 | 14 | 1 Agustus – 11 Oktober 2026 |
| Data Gabungan | 1.646.575 | - | Juli 2002 – Oktober 2026 |
| Batas Administrasi | 519 fitur | - | Data poligon ADM2 |

**Catatan:** Data NRT tidak memiliki kolom `type`. Oleh karena itu, informasi jenis sumber hotspot digunakan dari data arsip ketika menghitung proporsi hotspot nonvegetasi.

Data mentah tidak disertakan dalam repository karena ukurannya. Pengguna perlu mengunduh data secara mandiri mengikuti petunjuk di atas.

## Arsitektur dan Pipeline Proyek

Pipeline menggambarkan tahapan pengolahan data mulai dari penggabungan data hotspot, pemetaan spasial, pembentukan fitur wilayah, proses klasterisasi, hingga ekspor hasil untuk dashboard.

![Pipeline Proyek Klasterisasi Hotspot Kebakaran Indonesia](https://github.com/user-attachments/assets/0f916446-f677-430c-8421-b6e47fb05e97)

### Tahapan Pipeline

| Tahap | Skrip | Proses | Deskripsi |
|---|---|---|---|
| 01 | `01_ingest_quality.py` | Penggabungan dan pemeriksaan data | Menggabungkan data arsip dan NRT, kemudian memeriksa duplikasi, nilai kosong, dan kualitas data. |
| 02 | `02_spatial_mapping.py` | Pemetaan spasial | Mencocokkan koordinat hotspot dengan batas administrasi kabupaten/kota menggunakan GeoPandas. |
| 03 | `03_build_features.py` | Pembentukan fitur wilayah | Menghasilkan fitur karakteristik hotspot untuk Skenario A dan B. |
| 04 | `04_kmeans.py` | K-Means | Melakukan klasterisasi menggunakan Spark MLlib dengan variasi jumlah cluster k=2 hingga k=10. |
| 05 | `05_dbscan_stability.py` | DBSCAN dan stabilitas | Mengevaluasi stabilitas K-Means menggunakan 20 seed serta melakukan pengujian parameter DBSCAN. |
| 06 | `06_hybrid_ensemble.py` | Hybrid dan Ensemble | Menggabungkan pendekatan DBSCAN dan K-Means serta membandingkan hasil beberapa metode klasterisasi. |
| 07 | `07_type_profile.py` | Analisis sumber hotspot | Menghitung proporsi hotspot berdasarkan jenis sumber, termasuk sumber nonvegetasi. |
| 08 | `08_dashboard_export.py` | Ekspor dashboard | Menyiapkan data hasil klasterisasi dan data spasial untuk visualisasi Tableau Public. |
| 09 | `09_consistent_clusters.py` | Konsistensi cluster dan evaluasi akhir | Memperbarui label cluster, profil cluster, metrik evaluasi, dan hasil ekspor dashboard. |

### Fitur Wilayah

Pembentukan fitur dilakukan untuk merepresentasikan karakteristik hotspot pada setiap wilayah. Fitur yang digunakan meliputi:

1. **Hotspot per bulan:** rata-rata jumlah hotspot berdasarkan periode bulanan.
2. **Variasi antartahun:** menggambarkan perubahan jumlah hotspot dari tahun ke tahun.
3. **Proporsi hotspot malam:** menunjukkan persentase hotspot yang terdeteksi pada malam hari.
4. **Rata-rata FRP:** menggambarkan rata-rata Fire Radiative Power.
5. **Rata-rata confidence:** menggambarkan tingkat kepercayaan deteksi hotspot.

Fitur tersebut digunakan sebagai dasar pembentukan karakteristik wilayah dalam proses klasterisasi.

## Skenario Penelitian

Penelitian membandingkan dua skenario pengolahan data:

| Skenario | Data yang Digunakan | Periode |
|---|---|---|
| A – Arsip | Hotspot MODIS C6.1 arsip | Juli 2002 – Juli 2026 |
| B – Arsip + NRT | Data arsip ditambah data Near Real-Time | Juli 2002 – 11 Oktober 2026 |

Perbandingan ini digunakan untuk melihat perubahan karakteristik dan hasil klasterisasi ketika data hotspot terbaru ditambahkan.

## Metode Klasterisasi

### 1. K-Means

K-Means digunakan untuk mengelompokkan wilayah berdasarkan kemiripan karakteristik hotspot.

- Implementasi menggunakan Spark MLlib.
- Pengujian jumlah cluster dilakukan pada k=2 sampai k=10.
- Pengujian stabilitas menggunakan 20 seed pada tahap analisis scikit-learn.
- K-Means dengan k=4 digunakan sebagai salah satu acuan interpretasi hasil.

### 2. DBSCAN

DBSCAN digunakan untuk mengidentifikasi kelompok wilayah berdasarkan kepadatan data sekaligus mendeteksi wilayah yang memiliki karakteristik ekstrem.

Parameter yang digunakan:
- `eps = 0.9`
- `min_samples = 5`

DBSCAN menghasilkan dua cluster utama dan sejumlah wilayah yang dikategorikan sebagai noise.

**Tentang pemilihan parameter:** pada pencarian grid di `05_dbscan_stability.py` (Skenario A), tidak ada kombinasi yang memenuhi syarat 2–10 cluster dengan noise maksimal 15%. Parameter `eps=0.9` dan `min_samples=5` yang digunakan pada tahap 06 dan 09 menghasilkan 2 cluster dengan noise 17,14%, sedikit di atas batas tersebut. Pada `eps=1.0` dengan `min_samples=5`, noise turun menjadi 13,67% tetapi hanya terbentuk 1 cluster. Hasil lengkap tersedia di `results/dbscan_grid_A_min23.csv`.

### 3. Hybrid

Metode Hybrid menggabungkan DBSCAN dan K-Means. Wilayah yang dikategorikan sebagai noise oleh DBSCAN dikelompokkan kembali menggunakan K-Means agar seluruh wilayah yang dianalisis memperoleh label cluster.

### 4. Ensemble

Ensemble menggabungkan hasil beberapa metode klasterisasi melalui pendekatan co-association matrix dan Agglomerative Clustering untuk memperoleh hasil pengelompokan gabungan.

### 5. Penamaan dan Konsistensi Cluster

Tahap akhir dilakukan melalui `09_consistent_clusters.py`. Proses ini memperbarui penamaan cluster berdasarkan karakteristik rata-rata hotspot, variasi antartahun, dan proporsi sumber nonvegetasi.

Dengan demikian, label cluster tidak hanya berupa angka, tetapi juga memiliki profil karakteristik yang lebih mudah diinterpretasikan.

## Struktur Repository

```text
ProyekAkhir_20230140243/
│
├── code/
│   ├── 01_ingest_quality.py
│   ├── 02_spatial_mapping.py
│   ├── 03_build_features.py
│   ├── 04_kmeans.py
│   ├── 05_dbscan_stability.py
│   ├── 06_hybrid_ensemble.py
│   ├── 07_type_profile.py
│   ├── 08_dashboard_export.py
│   └── 09_consistent_clusters.py
│
├── data_raw/                  # Data mentah (tidak diunggah)
│
├── data_sample/               # Sampel data dan GeoJSON
│
├── models/                    # Label cluster dan matriks model
│
├── results/
│   └── dashboard/
│       ├── dashboard_regions_min23.csv
│       ├── adm2_clusters_min23.geojson
│       └── method_metrics_min23.csv
│
├── docs/
│   ├── Dashboard_v2.twbx       # Workbook Tableau
│   └── figures/                # Dokumentasi dan visualisasi
│
├── requirements.txt
└── README.md
```

**Catatan isi folder:**
- `data_sample/` berisi sampel data hotspot untuk melihat format data. GeoJSON di folder ini adalah salinan dari `results/dashboard/adm2_clusters_min23.geojson`.
- `models/` berisi label cluster dan matriks fitur dalam format CSV (salinan dari `results/`). Repository tidak menyimpan objek model terlatih.

## Lingkungan dan Teknologi

Lingkungan pengembangan yang digunakan:

| Komponen | Versi / Teknologi |
|---|---|
| Sistem Operasi | Ubuntu 24.04 melalui WSL2 |
| Python | 3.12.3 |
| Hadoop | 3.4.1 |
| Spark CLI | 3.5.9 |
| PySpark | 4.2.1 |
| Java default terminal | OpenJDK 1.8.0_512 |
| Java untuk SparkSession (PySpark 4.2.1) | OpenJDK 17.0.21 |
| Penyimpanan | HDFS |
| Pemrosesan Big Data | PySpark |
| Klasterisasi | Spark MLlib dan scikit-learn |
| Pemetaan spasial | GeoPandas |
| Visualisasi | Tableau Public |

**Catatan kompatibilitas Java:** Java default pada terminal pengembangan adalah OpenJDK 1.8.0_512, dan `SPARK_HOME` mengarah ke Spark 3.5.9. PySpark 4.2.1 membutuhkan Java 17 atau lebih baru. Sebelum menjalankan skrip yang menggunakan SparkSession, kosongkan `SPARK_HOME` dan arahkan `JAVA_HOME` ke Java 17 (lihat bagian Menjalankan Pipeline). Pengujian pembuatan SparkSession dengan pengaturan tersebut berhasil menggunakan Spark 4.2.1 dan Java 17.0.21.

### Instalasi Dependensi

Buat virtual environment dan aktifkan:

```bash
python3 -m venv ~/venv-bda
source ~/venv-bda/bin/activate
```

Instal dependensi:

```bash
pip install -r requirements.txt
```

Pastikan Hadoop, HDFS, Java, dan Spark telah dikonfigurasi sesuai kebutuhan lingkungan.

## Menjalankan Pipeline

Jalankan seluruh tahapan secara berurutan dari direktori repository.

### 1. Konfigurasi Direktori

```bash
export PROJ=/path/ke/ProyekAkhir_20230140243
export HDFS_URI=hdfs://localhost:9000
```

Sesuaikan `PROJ` dengan lokasi repository pada lingkungan WSL.

### 2. Menyiapkan HDFS

Nyalakan layanan Hadoop:

```bash
start-dfs.sh
```

Buat direktori penyimpanan:

```bash
hdfs dfs -mkdir -p /proyek_akhir/raw
hdfs dfs -mkdir -p /proyek_akhir/clean
hdfs dfs -mkdir -p /proyek_akhir/features
hdfs dfs -mkdir -p /proyek_akhir/results
```

Unggah data mentah:

```bash
hdfs dfs -put -f $PROJ/data_raw/fire_archive_M-C61_820870.csv /proyek_akhir/raw/
hdfs dfs -put -f $PROJ/data_raw/fire_nrt_M-C61_820870.csv /proyek_akhir/raw/
hdfs dfs -put -f $PROJ/data_raw/indonesia_adm2.geojson /proyek_akhir/raw/
```

### 3. Menjalankan Pemrosesan dan Klasterisasi

Pastikan `JAVA17` menunjuk ke direktori instalasi Java 17 atau lebih baru yang benar-benar tersedia pada sistem.

Contoh konfigurasi:

```bash
unset SPARK_HOME
export JAVA17=/usr/lib/jvm/java-17-openjdk-amd64
export JAVA_HOME=$JAVA17
export PATH="$JAVA_HOME/bin:$PATH"
```

Jalankan skrip sesuai urutan:

```bash
python $PROJ/code/01_ingest_quality.py
python $PROJ/code/02_spatial_mapping.py
python $PROJ/code/03_build_features.py
python $PROJ/code/04_kmeans.py
python $PROJ/code/05_dbscan_stability.py
python $PROJ/code/06_hybrid_ensemble.py
python $PROJ/code/07_type_profile.py
python $PROJ/code/08_dashboard_export.py
python $PROJ/code/09_consistent_clusters.py
```

**Penting:** Perintah di atas merupakan urutan pipeline. Pastikan konfigurasi HDFS, direktori input-output, dan Java telah sesuai dengan implementasi skrip sebelum menjalankan ulang seluruh proses. Skrip yang menggunakan SparkSession harus dijalankan dengan Java 17+ untuk PySpark 4.2.1.

## Hasil Pengolahan

### 1. Seleksi Wilayah

Dari total 519 fitur batas administrasi ADM2, sebanyak 461 wilayah digunakan dalam proses klasterisasi dengan ambang minimum 23 hotspot.

Sebanyak 58 wilayah tidak digunakan, dengan rincian:
- 46 wilayah tidak memenuhi ambang minimum hotspot.
- 7 wilayah memiliki jumlah hotspot nol.
- 5 entitas bukan wilayah administrasi yang digunakan dalam analisis.

Terdapat pula 4.011 baris hotspot yang tidak memiliki `shapeID`. Data tersebut tetap dipertahankan dalam proses pengolahan, tetapi tidak digunakan sebagai fitur wilayah.

### 2. Hasil K-Means (k=4)

Hasil K-Means pada kedua skenario:

| Profil Cluster | Skenario A | Skenario B |
|---|---:|---:|
| Intensitas sedang dan stabil | 193 | 194 |
| Intensitas tinggi | 102 | 98 |
| Intensitas rendah tetapi tidak stabil | 90 | 92 |
| Dominan sumber nonvegetasi | 76 | 77 |
| **Total wilayah** | **461** | **461** |

Hasil menunjukkan adanya perubahan jumlah anggota cluster setelah data NRT ditambahkan, tetapi profil umum wilayah masih dapat dibandingkan antara kedua skenario.

### 3. Hasil DBSCAN

Dengan parameter `eps=0.9` dan `min_samples=5`, DBSCAN menghasilkan dua cluster utama pada masing-masing skenario.

| Keterangan | Skenario A | Skenario B |
|---|---:|---:|
| Total wilayah | 461 | 461 |
| Jumlah cluster utama | 2 | 2 |
| Wilayah noise | 79 | 82 |
| Persentase noise | 17,14% | 17,79% |
| Wilayah non-noise | 382 | 379 |
| Cluster "Intensitas sedang, stabil" | 371 | 376 |
| Cluster kedua | 11 (Intensitas tinggi) | 3 (Intensitas rendah, tidak stabil) |

Profil cluster kedua berbeda antara kedua skenario, sehingga cluster tersebut tidak dapat dibandingkan secara langsung.

DBSCAN membantu mengidentifikasi wilayah dengan karakteristik ekstrem yang tidak tergabung dalam kelompok padat.

### 4. Evaluasi Metode

Evaluasi menggunakan Silhouette Score dan Davies-Bouldin Index (DBI). Untuk DBSCAN, evaluasi dihitung hanya pada data non-noise.

| Metode | Skenario A: Silhouette | Skenario A: DBI | Skenario B: Silhouette | Skenario B: DBI |
|---|---:|---:|---:|---:|
| K-Means k=2 | 0,2810 | 1,3550 | 0,2790 | 1,3611 |
| K-Means k=4 | 0,2462 | 1,2662 | 0,2481 | 1,2852 |
| K-Means k=6 | 0,2374 | 1,1668 | 0,2297 | 1,2185 |
| DBSCAN | 0,3649 | 0,6706 | 0,1973 | 0,8393 |
| Hybrid | 0,1851 | 1,7019 | 0,1140 | 1,4809 |
| Ensemble k=2 | 0,3032 | 1,6008 | 0,2672 | 1,8279 |
| Ensemble k=4 | 0,1840 | 1,8345 | 0,1461 | 1,9320 |
| Ensemble k=6 | 0,1609 | 1,7172 | 0,1334 | 1,3166 |

**Catatan interpretasi:**
- Tabel ini memakai Silhouette dari scikit-learn. Nilai pada pemilihan k di tahap 04 (misalnya 0,438 untuk K-Means k=2 Skenario A) dihitung oleh Spark, yang secara default memakai jarak Euclidean kuadrat, sehingga angkanya berbeda.
- Untuk Ensemble k=2 Skenario B, evaluasi tanpa noise hanya menyisakan 1 cluster sehingga metriknya kosong.
- Silhouette Score yang lebih tinggi menunjukkan pemisahan cluster yang lebih baik.
- DBI yang lebih rendah menunjukkan cluster yang lebih kompak dan terpisah.
- Metrik DBSCAN dihitung hanya pada wilayah non-noise, sehingga tidak sepenuhnya sebanding dengan metode yang mengevaluasi seluruh 461 wilayah.
- Pemilihan metode tidak hanya mempertimbangkan skor evaluasi, tetapi juga cakupan wilayah dan kemudahan interpretasi hasil.

### 5. Output Utama

Hasil akhir yang digunakan untuk analisis dan dashboard:

| Berkas | Keterangan |
|---|---|
| `results/dashboard/dashboard_regions_min23.csv` | Data wilayah, fitur, dan label cluster untuk dashboard |
| `results/dashboard/adm2_clusters_min23.geojson` | Data spasial wilayah beserta hasil klasterisasi |
| `results/dashboard/method_metrics_min23.csv` | Perbandingan metrik evaluasi antar-metode dan skenario |

## Keterbatasan Penelitian

1. **Perbedaan atribut data:** Kolom `type` tersedia pada data arsip, tetapi tidak tersedia pada data NRT. Analisis sumber hotspot nonvegetasi menggunakan informasi dari data arsip.
2. **Periode data NRT:** Data NRT yang digunakan hanya mencakup 1 Agustus hingga 11 Oktober 2026. Periode ini bertepatan dengan musim puncak kebakaran di sejumlah wilayah, sehingga penambahan data NRT dapat memengaruhi intensitas hotspot pada Skenario B.
3. **Hotspot bukan selalu kebakaran vegetasi:** Sebagian deteksi dapat berasal dari gunung api, sumber panas statis di darat, dan area lepas pantai.
4. **Wilayah tanpa pemetaan:** Sebanyak 4.011 baris data tidak memiliki `shapeID`, sehingga tidak dapat digunakan dalam pembentukan fitur wilayah ADM2.
5. **Perbedaan implementasi metode:** K-Means utama dijalankan menggunakan Spark MLlib, sedangkan DBSCAN, Hybrid, Ensemble, dan analisis stabilitas menggunakan scikit-learn.
6. **Evaluasi DBSCAN:** Perhitungan metrik DBSCAN hanya melibatkan data non-noise, sehingga interpretasinya perlu mempertimbangkan perbedaan jumlah sampel dengan metode lain.

## Referensi

- NASA FIRMS. [Fire Information for Resource Management System](https://firms.modaps.eosdis.nasa.gov/).
- geoBoundaries. [Global Administrative Boundaries](https://www.geoboundaries.org/).
- Apache Hadoop. [Official Documentation](https://hadoop.apache.org/docs/).
- Apache Spark. [Official Documentation](https://spark.apache.org/docs/latest/).
- GeoPandas. [Official Documentation](https://geopandas.org/).
- scikit-learn. [Official Documentation](https://scikit-learn.org/).
