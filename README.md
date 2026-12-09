# Phát hiện gian lận giao dịch thương mại điện tử với Big Data

**Hadoop HDFS · Spark SQL · Machine Learning · Kafka · Spark Structured Streaming**

Đồ án nhóm môn Big Data xây dựng quy trình phân tích giao dịch từ lưu trữ, truy vấn nghiệp vụ đến phát hiện gian lận và mô phỏng cảnh báo theo micro-batch. Phiên bản V2 cải thiện quy trình thực nghiệm ML và sử dụng chung một bộ biến đổi đặc trưng, model và ngưỡng cho batch/streaming.

| Dữ liệu | Kết quả ML V2 | Streaming |
|---|---|---|
| 300.000 giao dịch tổng hợp; 14.994 fraud (4,998%) | AP **0.3275**; ROC-AUC **0.7575** trên test theo thời gian | Demo Kafka/Spark V1 đã ghi nhận; replay V2 offline 30 giao dịch đã kiểm tra |

[Báo cáo cập nhật V2](docs/Big%20Data%20-%20V2.docx) · [Báo cáo học phần gốc](docs/Big%20Data.docx) · [Kết quả test V2](results/test_metrics.json)

> V2 là bản cải tiến sau đồ án. Báo cáo V1 giữ lại như hồ sơ học phần; số liệu ML và các ước lượng kinh doanh V1 không còn là kết quả hiện hành. V2 ML đã chạy thực tế bằng scikit-learn local; tích hợp Kafka/Spark V2 chưa được chạy lại.

## 1. Kiến trúc hệ thống

```mermaid
flowchart LR
    A[CSV giao dịch] --> B[Hadoop HDFS]
    B --> C[Spark SQL - phân tích batch]
    B --> D[Huấn luyện ML local]
    A --> D
    D --> E[Pipeline joblib + threshold]
    F[Python Producer] --> G[Kafka topic]
    G --> H[Spark Structured Streaming]
    H --> I[foreachBatch - shared preprocessing]
    E --> I
    I --> J[Fraud score và nhãn cảnh báo]
```

HDFS và Spark SQL là nền tảng lưu trữ, phân tích của đồ án gốc. V2 dùng Pandas/scikit-learn trên 300.000 dòng để tái lập nhanh; Spark đọc HDFS tùy chọn. Luồng streaming mới sử dụng `foreachBatch` để chấm điểm tại driver, với giới hạn 1.000 offsets/micro-batch. Đây **không phải** benchmark ML phân tán hay hệ thống production.

## 2. Dữ liệu và phân tích nghiệp vụ

- Dataset tổng hợp, 16 cột, từ 29/01/2024 đến 17/02/2024. Mỗi giao dịch có nhãn `Is Fraudulent`, số tiền, thời gian, phương thức thanh toán, loại sản phẩm, thiết bị và tuổi tài khoản.
- 300.000 Transaction ID riêng biệt; tỷ lệ lớp dương 4,998%. Dữ liệu không kèm trong gói cập nhật.
- Chapter 2: EDA, phân phối nhãn và các tín hiệu rủi ro.
- Chapter 4: Spark SQL phân tích fraud rate theo thời gian, thanh toán, địa chỉ, danh mục, giao dịch bất thường và moving average.
- 1,92% bản ghi có `Transaction Hour` không khớp giờ của timestamp; V2 dùng timestamp làm nguồn chuẩn. Đây là lựa chọn nhất quán, không khẳng định trường giờ gốc bị sai trong mọi trường hợp.

## 3. Machine Learning V2: đánh giá theo thời gian

| Tập | Số dòng | Fraud | Khoảng thời gian (2024) |
|---|---:|---:|---|
| Train | 210.000 | 10.508 | 29/01 – 11/02 |
| Validation | 45.000 | 2.231 | 11/02 – 14/02 |
| Test | 45.000 | 2.255 | 14/02 – 17/02 |

Ranh giới timestamp chính xác có trong [splits.csv](results/splits.csv); không có timestamp trùng giữa hai tập kề nhau.

1. Đặc trưng giao dịch: log số tiền, số lượng, tuổi tài khoản, tuổi khách hàng, khung giờ, độ khớp địa chỉ, tương tác giữa số tiền/thời gian/tài khoản mới, OHE cho biến phân loại.
2. Không dùng ID, nhãn, thông tin định danh thô hay Target Encoding làm feature. Tuổi không hợp lệ được coi là thiếu; median imputation, scaling, OHE và class weights chỉ fit trên Train.
3. Huấn luyện Logistic Regression, Random Forest và Histogram Gradient Boosting.
4. Chọn model theo Average Precision (AP) trên Validation; chọn threshold tối đa F2 trên Validation. Không dùng Test để chọn model hay threshold.
5. Test chỉ đánh giá model đã chọn. AP là Average Precision, không phải tích phân PR-AUC theo hình thang.

### So sánh mô hình (Validation)

| Mô hình | AP | ROC-AUC | F2 tại threshold validation |
|---|---:|---:|---:|
| Histogram Gradient Boosting | 0.3228 | 0.7551 | 0.4187 |
| Random Forest | 0.2999 | 0.7526 | 0.4196 |
| Logistic Regression | 0.2660 | 0.7525 | 0.4209 |

### Kết quả cuối (Test theo thời gian)

| Metric | Histogram Gradient Boosting |
|---|---:|
| Average Precision | **0.3275** |
| Random-ranking AP baseline | 0.0501 |
| ROC-AUC | 0.7575 |
| F2 | 0.4177 |
| Precision | 0.2294 |
| Recall | 0.5255 |
| Threshold khóa từ Validation | 0.675286 |

![Precision Recall curve V2](assets/test_pr_curve.png)

| Thực tế / dự đoán | Non-fraud | Fraud |
|---|---:|---:|
| Non-fraud | 38,764 | 3,981 |
| Fraud | 1,070 | 1,185 |

AP cao hơn baseline khoảng 6,54 lần. Tuy nhiên, 3.981 cảnh báo giả trên 42.745 giao dịch hợp lệ (FPR 9,31%) cho thấy chi phí vận hành cần được đánh giá. Cảnh báo không đồng nghĩa ngăn chặn thiệt hại. Score của model dùng class weighting chưa được calibration; không diễn giải là xác suất gian lận thực tế.

## 4. Fraud Detection Streaming

Mục tiêu là mô phỏng cách một hệ thống nhận giao dịch qua Kafka, phân tích theo micro-batch và xuất tín hiệu để Risk Operations xem xét.

**Minh chứng đồ án gốc (V1):** Kafka producer đã gửi 30 giao dịch chọn lọc; Spark Structured Streaming đã xuất dự đoán theo batch với GBT/Spark MLlib. Hình trích báo cáo gốc, không phải kết quả V2.

![Minh chứng streaming V1](assets/legacy_streaming_output.png)

**V2:** code producer/consumer đã được cập nhật để dùng chung `fraud_features.py`, `fraud_pipeline.joblib` và `config.json`. Replay offline 30 giao dịch liên tiếp đầu tập test (đã thay ID và địa chỉ bằng giá trị demo giữ nguyên trạng thái khớp) cho kết quả trùng với batch inference. File [offline_replay.csv](results/offline_replay.csv) chứa kết quả thật. Chưa chạy lại Kafka broker/Spark connector cho V2; không có số liệu latency/throughput V2.

## 5. Cấu trúc và cách chạy

| File | Vai trò |
|---|---|
| src/chapter2_eda.ipynb, src/chapter4_spark_sql.ipynb | Giữ nguyên từ đồ án |
| src/chapter5_mllib.ipynb | Notebook điều phối ML V2 (tên file giữ để tương thích) |
| src/train_fraud.py, src/fraud_features.py | Huấn luyện và preprocessing dùng chung |
| src/chapter6_streaming_prepare.ipynb | Offline replay và hướng dẫn streaming |
| src/produce_fraud.py, src/stream_fraud.py | Producer và consumer V2 |
| models/ | Model joblib và cấu hình ngưỡng |
| results/, assets/ | Kết quả thực nghiệm và hình minh họa |
| docs/Big Data - V2.docx | Báo cáo kết quả cập nhật |

### ML local (đã chạy)

Môi trường thực nghiệm: Python 3.13.5, scikit-learn 1.8.0.

```bash
pip install -r requirements.txt
python src/train_fraud.py --data data/fraud_300k_raw_temporal.csv
```

Đặt CSV gốc trong thư mục `data/` hoặc truyền đường dẫn bất kỳ. Nếu HDFS đã hoạt động, có thể truyền `--data hdfs://localhost:9000/final/fraud_300k_raw_temporal.csv` sau khi cài PySpark tương thích. Notebook chương 5 gọi cùng script; không cần chạy lại nếu chỉ đọc kết quả đã lưu.

### Kafka / Spark V2 (hướng dẫn triển khai, chưa kiểm chứng tích hợp)

Cài thêm `requirements-streaming.txt` nếu chưa có Spark/Kafka client. Khởi động Kafka broker, tạo topic `fraud-transactions-v2`, sau đó chạy consumer và producer trong hai terminal. Ví dụ với Spark 4.x (Scala 2.13), thay `SPARK_VERSION` bằng đúng phiên bản đang cài:

```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:SPARK_VERSION src/stream_fraud.py
```

```bash
python src/produce_fraud.py
```

Consumer mặc định sử dụng `earliest` khi tạo checkpoint mới; dùng checkpoint khác để replay lại. Trigger 5 giây là cấu hình micro-batch, không phải độ trễ đo được. Chỉ load artifact joblib từ nguồn đáng tin cậy và dùng phiên bản thư viện khớp với lúc huấn luyện.

## 6. Hạn chế và hướng phát triển

- Dữ liệu tổng hợp, chỉ kéo dài khoảng 19 ngày, chưa chứng minh khả năng generalize trên giao dịch thực; tập test V2 được tạo lại từ dataset từng dùng trong V1, không phải một dataset bên ngoài hoàn toàn mới.
- Kết quả V2 và V1 khác protocol, feature và thư viện; không thể quy kết chênh lệch metric chỉ do leakage.
- Chưa kiểm chứng throughput, fault tolerance hoặc triển khai cluster nhiều node. Streaming hiện dùng driver-side scoring.
- Hướng tiếp theo: dữ liệu thật được phép sử dụng, temporal backtesting, calibration, cost-based threshold, monitoring, kiểm chứng tích hợp Kafka/Spark và kiểm thử tải.

Đồ án nhóm môn Big Data. Kết quả mô phỏng không đại diện cho hiệu quả phát hiện gian lận của một doanh nghiệp thực tế.
