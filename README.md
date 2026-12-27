# Kho dữ liệu cho vay cầm cố

Pipeline dữ liệu hằng ngày cho một công ty cho vay có tài sản đảm bảo. Dữ liệu từ ba hệ thống nguồn được gom vào một kho dữ liệu trung tâm, kiểm tra, rồi phục vụ dashboard và bản tin cho ban điều hành.

Công ty và toàn bộ dữ liệu trong project là **giả lập**, do [`simulator/`](simulator) sinh ra từ một con số khởi tạo. Nhờ vậy đáp án đúng được biết trước, và test so được kết quả của kho với đáp án đó.

![Dashboard danh mục cho vay](docs/dashboard.png)

## Kiến trúc

```mermaid
flowchart LR
    subgraph src [Hệ thống nguồn]
        A[(PostgreSQL<br/>hệ thống cho vay)]
        B[REST API<br/>giá tài sản]
        C[[Kafka<br/>sự kiện app]]
    end
    subgraph dwh [Kho dữ liệu - PostgreSQL 18]
        R[(raw)]
        D[dbt<br/>staging, intermediate]
        M[(marts<br/>star schema)]
    end
    L[/Data lake Parquet<br/>ổ đĩa hoặc S3/]
    S[Spark<br/>gom lượt truy cập]
    A -- "tăng dần theo ngày" --> R
    B -- "phân trang, thử lại" --> R
    C -- "commit offset sau khi ghi" --> R
    R --> L --> S --> R
    R -- "đối soát với nguồn" --> D --> M
    M -- "đối soát số tiền" --> V[Dashboard Streamlit]
    M --> T[Bản tin hằng ngày<br/>Claude hoặc mẫu có sẵn]
```

Airflow chạy các bước này lúc 01:00 mỗi ngày cho dữ liệu của ngày hôm trước. Lịch sử chạy, kết quả kiểm tra, bản ghi lỗi và cảnh báo nằm trong schema `ops`.

## Kỹ năng và chỗ xem code

| Kỹ năng | Chỗ xem |
|---|---|
| SQL: window function, range join, CTE | [`fct_loan_daily.sql`](dbt/models/marts/fct_loan_daily.sql), [`int_installment_ranges.sql`](dbt/models/intermediate/int_installment_ranges.sql) |
| Data warehouse: Fact, Dimension, SCD loại 2 | [`dbt/models/marts/`](dbt/models/marts), [`dim_customer.sql`](dbt/models/marts/dim_customer.sql) |
| Python, Pandas, gọi API | [`extract_prices.py`](pipeline/extract_prices.py) |
| ETL tăng dần từ cơ sở dữ liệu quan hệ | [`extract_oltp.py`](pipeline/extract_oltp.py) |
| Kafka | [`load_events.py`](pipeline/load_events.py) |
| Spark | [`visits.py`](pipeline/visits.py), [`sessionize.py`](pipeline/sessionize.py) |
| Databricks: Delta Lake, Auto Loader, job nhiều task | [`lakehouse/steps.py`](lakehouse/steps.py), [`databricks.yml`](databricks.yml) |
| dbt | [`dbt/`](dbt) |
| Airflow | [`lending_daily.py`](airflow/dags/lending_daily.py) |
| Chất lượng dữ liệu, xử lý lỗi | [`quality.py`](pipeline/quality.py), [`ops.py`](pipeline/ops.py) |
| Data lake trên Amazon S3 | [`lake.py`](pipeline/lake.py) |
| Linux, Docker, CI | [`scripts/`](scripts), [`docker-compose.yml`](docker-compose.yml), [`ci.yml`](.github/workflows/ci.yml) |
| Ứng dụng AI | [`brief.py`](pipeline/brief.py) |

## Chạy thử

### Với Docker

Cần Docker và khoảng 4 GB RAM còn trống.

```bash
docker compose up -d --build
```

Lần đầu, dịch vụ `setup` nạp lịch sử đến 30/11/2026. Sau đó Airflow tự chạy bù từng ngày từ 01/12/2026.

| Trang | Địa chỉ |
|---|---|
| Dashboard | http://localhost:8501 |
| Airflow | http://localhost:8080 |
| API giá tài sản | http://localhost:8001/docs |
| PostgreSQL | `localhost:5433`, tài khoản `pawn` / `pawn`, database `dwh` |

Máy yếu có thể giảm quy mô dữ liệu: `SIM_SCALE=0.2 docker compose up -d --build`.

### Không có Docker

Cần Python 3.12, PostgreSQL 17 trở lên và Java 17 hoặc 21. Sự kiện app được đọc từ file thay cho Kafka; nếu có sẵn một broker thì đặt `EVENT_TRANSPORT=kafka` và `KAFKA_BOOTSTRAP`. Trên Windows, chạy trong Git Bash và thay `.venv/bin/activate` bằng `.venv/Scripts/activate`.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
bash scripts/get_jdbc_driver.sh
createdb oltp && createdb dwh
cp .env.example .env        # sửa thông tin PostgreSQL và đặt EVENT_TRANSPORT=file

uvicorn simulator.price_api:app --port 8001 &
bash scripts/setup.sh
python -m pipeline run --from 2026-12-01 --to 2026-12-07 --simulate
python -m streamlit run dashboard/app.py
```

Mỗi bước cũng chạy riêng được, ví dụ `python -m pipeline extract --date 2026-12-05`. Airflow, cron và CI đều gọi đúng những lệnh này.

## Mô hình dữ liệu

| Bảng | Loại | Mỗi dòng là |
|---|---|---|
| `fct_disbursement` | Transaction fact | một hợp đồng, vào ngày giải ngân |
| `fct_payment` | Transaction fact | một khoản thu, đã tách thành phí, lãi và gốc |
| `fct_loan_daily` | Periodic snapshot | một hợp đồng còn dư nợ trong một ngày: dư nợ, số ngày quá hạn, nhóm nợ, giá trị tài sản |
| `fct_application` | Accumulating snapshot | một hồ sơ trên app, với thời điểm qua từng bước |
| `dim_customer` | Dimension, SCD loại 2 | một giai đoạn mà thông tin khách không đổi |
| `dim_branch`, `dim_product`, `dim_date` | Dimension | chi nhánh, sản phẩm, ngày |
| `mart_*` | Bảng tổng hợp | dư nợ, dòng tiền, chất lượng theo tháng giải ngân, phễu app |

Họ tên, số điện thoại và số giấy tờ dừng lại ở tầng staging. Các tầng sau chỉ có mã băm, và tài khoản `analyst` chỉ đọc được `marts`.

## Khi có sự cố

| Tình huống | Pipeline làm gì | Test |
|---|---|---|
| Chạy lại một ngày đã chạy | Kết quả không đổi, kể cả khi dựng lại từ đầu | [`test_warehouse.py`](tests/test_warehouse.py) |
| Pipeline nghỉ bốn ngày | Một lần chạy sau đó lấy đủ dữ liệu bị lỡ, và sửa cả số dư ngày trước khi nghỉ nếu có khoản thu bị huỷ | [`test_warehouse.py`](tests/test_warehouse.py) |
| Sập sau khi ghi kho nhưng chưa commit offset Kafka | Đọc lại, không mất và không nhân đôi sự kiện | [`test_kafka.py`](tests/test_kafka.py) |
| Sự kiện hỏng, sai kiểu dữ liệu hoặc sai giờ máy | Đưa vào bảng cách ly và topic lỗi, không chặn các sự kiện phía sau | [`test_events.py`](tests/test_events.py), [`test_kafka.py`](tests/test_kafka.py) |
| API trả lỗi 429 hoặc 503 | Đợi rồi thử lại | [`test_prices.py`](tests/test_prices.py) |
| Giá thiếu hoặc gõ thừa số 0 | Cách ly, tạm dùng giá gần nhất | [`test_prices.py`](tests/test_prices.py) |
| Kho thiếu dòng hoặc lệch tiền so với nguồn | Dừng trước khi số sai lên báo cáo, và gửi cảnh báo | [`test_warehouse.py`](tests/test_warehouse.py) |
| Khoản thu bị huỷ rồi nhập lại | Số dư ba ngày gần nhất được tính lại ở mỗi lần chạy | [`fct_loan_daily.sql`](dbt/models/marts/fct_loan_daily.sql) |

## Kiểm thử

Sau khi cài như phần *Không có Docker*:

```bash
pip install -r requirements-dev.txt
bash scripts/get_delta_jars.sh   # Delta Lake, cho test của bản Databricks
ruff check . && python -m pytest
```

Test quan trọng nhất chạy toàn bộ pipeline trên một công ty thu nhỏ, rồi so số dư, tiền quá hạn và số ngày quá hạn của từng hợp đồng theo từng ngày với một cách tính bằng Python không dùng chung dòng code nào với SQL. Thử cố tình dời hạn trả sớm một ngày: cả 42 kiểm tra của dbt vẫn đạt, chỉ test này phát hiện ra.

Kafka và S3 được giả lập ngay trong test, nên chỉ cần PostgreSQL và Java. Test của DAG chạy riêng với Airflow, xem [`ci.yml`](.github/workflows/ci.yml).

## Kết quả đo được

Chạy 25 ngày liên tiếp (01/12 đến 25/12/2026) trên máy Ryzen 5 5600X, 16 GB RAM, không dùng Docker:

| | |
|---|---|
| Khách hàng, hợp đồng, khoản thu | 30.206, 43.210 và 233.569 |
| Số dư theo ngày (`fct_loan_daily`) | 1.336.311 dòng |
| Sự kiện app nhận được | 260.991, trong đó 1.007 bị cách ly và 2.598 trùng lặp |
| Thời gian xử lý một ngày | 19 đến 56 giây, trung vị 37 giây |
| Kiểm tra dữ liệu | 1.397 lượt (55 đến 56 mỗi ngày), tất cả đều đạt |

Lần chạy trên đọc sự kiện từ file. Chạy lại đủ 25 ngày qua một broker Kafka 4.3.2 thật thì cả 21 bảng của `raw` và `marts` giống hệt.

Sau đó pipeline nghỉ trong khi năm ngày sự kiện (52.355 tin) dồn lại trên Kafka. Tiến trình nạp bị giết hai lần giữa chừng, rồi broker bị tắt đột ngột. Bật lại và chạy đúng một lần là bắt kịp: 51.619 sự kiện hợp lệ được gửi, kho nhận đúng 51.619. Phép thử này còn tìm ra một lỗi thật, đã sửa: 5 trong 1,44 triệu số dư vẫn là số cũ, vì khoản thu của ngày trước khi nghỉ bị huỷ trong lúc nghỉ. Giờ chạy bù một lần, chạy riêng từng ngày và dựng lại từ đầu đều cho cùng số dư.

![Trang vận hành: lần chạy gần nhất, kết quả kiểm tra và bản ghi bị cách ly](docs/operations.png)

## Bản Databricks của bước Spark

Luồng sự kiện app còn có một bản chạy trên Databricks, tách riêng khỏi pipeline chính. Hai bản dùng chung code quyết định sự kiện nào hợp lệ ([`event_rules.py`](pipeline/event_rules.py)) và cách gom lượt truy cập ([`visits.py`](pipeline/visits.py)).

| Task | Việc làm |
|---|---|
| `bronze` | Auto Loader nạp các file mới, giữ nguyên từng dòng |
| `silver` | Tách dòng hỏng kèm lý do, `MERGE` để mỗi sự kiện chỉ có một lần |
| `gold` | Gom lượt truy cập, thay trọn những ngày bị ảnh hưởng trong một giao dịch Delta |
| `check` | Dừng job nếu các bảng mâu thuẫn nhau hoặc quá 2% số dòng bị hỏng |

Mỗi bước tự tìm phần dữ liệu mới hơn kết quả gần nhất của nó. Vì vậy chạy lại không làm sai số, và ngày nào bị lỗi thì lần sau được bù.

**Đã chạy trên Databricks Free Edition** với đủ 25 ngày sự kiện (260.991 dòng): cả job mất khoảng 2 phút, cho ra 257.386 sự kiện và 152.624 lượt truy cập giống từng giá trị với kho PostgreSQL. Chạy lại lần nữa không đổi gì. Test trong repo chạy trên máy với Delta Lake 4.5 và Spark Connect, đọc file bằng Spark thường vì Auto Loader chỉ có trên Databricks.

Để chạy, cần một workspace có Unity Catalog và serverless, ví dụ bản miễn phí Databricks Free Edition, cùng [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install):

```bash
databricks auth login --host https://<workspace của bạn>
databricks bundle deploy
databricks fs cp -r data/events dbfs:/Volumes/workspace/lending/files/events
databricks bundle run clickstream
```

Catalog mặc định là `workspace`; nếu tên khác, thêm `--var catalog=<tên>` vào hai lệnh `bundle` và sửa đường dẫn ở lệnh `fs cp`. Lịch chạy hằng ngày được tạo ở trạng thái tạm dừng. Bản này cần sự kiện dạng file, tức là pipeline chính chạy với `EVENT_TRANSPORT=file`.

## Bản tin viết bằng AI

Mỗi sáng pipeline ghi một bản tin ngắn cho ban điều hành. Mọi con số được tính bằng SQL trước, Claude chỉ diễn đạt. Bản tin nào chứa con số không có trong dữ liệu đầu vào sẽ bị loại, và pipeline dùng mẫu có sẵn thay thế. Chỉ số liệu tổng hợp được gửi đi, không có dữ liệu cá nhân.

Mặc định pipeline dùng mẫu có sẵn, không gọi API và không tốn phí. Để bật Claude:

```bash
ant auth login   # or set ANTHROPIC_API_KEY, ant CLI: https://platform.claude.com/docs/en/cli-sdks-libraries/cli/quickstart
export BRIEF_WRITER=claude
```

Trong Docker, đặt `BRIEF_WRITER` và `ANTHROPIC_API_KEY` trong file `.env`. Model `claude-opus-5-6` yêu cầu lưu dữ liệu gửi lên trong 30 ngày.

## Giới hạn

- Bộ Docker Compose mới chạy trong CI ([`ci.yml`](.github/workflows/ci.yml)): mỗi lần đẩy code lên `main`, Airflow tự nạp ngày 01/12/2026 qua Kafka với 10% lượng dữ liệu, rồi CI kiểm tra dashboard có phản hồi. Chưa chạy nhiều ngày liên tục theo lịch. Các số đo ở trên lấy từ lần chạy trực tiếp trên Windows.
- Dữ liệu là giả lập. Các chỉ số nợ mô phỏng cách phân nhóm nợ của Ngân hàng Nhà nước, không dùng cho báo cáo thật.
- Bản Databricks đã chạy bằng tay, chưa chạy theo lịch nhiều ngày. File sự kiện được tải lên bằng lệnh, chưa có bước tự động.
- Chưa chạy trên AWS thật. Phần S3 mới được kiểm tra với một S3 giả lập.
- Spark chạy trên một máy. Lượng sự kiện hiện tại chưa thật sự cần Spark; bước này cho thấy cách tách xử lý log ra khỏi database.
- Trích tăng dần dựa vào `updated_at`, nên chỉ thấy trạng thái cuối cùng trước mỗi lần chạy và không thấy dòng bị xoá hẳn ở nguồn (đối soát số dòng sẽ báo lệch). Muốn bắt mọi thay đổi thì cần CDC, ví dụ Debezium.
- Airflow và dashboard không có đăng nhập, nên chỉ mở cổng trên máy đang chạy.

## Cấu trúc thư mục

```
simulator/   hệ thống nguồn giả lập: database cho vay, API giá, sự kiện app
pipeline/    các bước trích, nạp, kiểm tra và bản tin (python -m pipeline <bước> --date <ngày>)
lakehouse/   bản Databricks của bước Spark
dbt/         mô hình staging, intermediate, marts và test dữ liệu
airflow/     lịch chạy hằng ngày
dashboard/   dashboard Streamlit
scripts/     script Bash để cài đặt và vận hành
tests/       unit test và test toàn hệ thống
```
