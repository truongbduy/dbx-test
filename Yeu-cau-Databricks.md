# Yêu cầu và kiến trúc dự án Databricks

**Bản nháp v0.1 · 09/12/2026**

## 1. Mục tiêu và phạm vi

Xây dựng một dự án batch nhỏ để thực hành Medallion Architecture, Data Vault, hai cách transform, kiểm thử, CI/CD, MLOps và gửi báo cáo định kỳ bằng AI. Đề xuất dùng bài toán bán lẻ với ba tập CSV giả lập gồm khách hàng, đơn hàng và dòng hàng. Mỗi batch ngày có thể chứa bản ghi mới, bản sửa và bản trùng để kiểm tra xử lý gia tăng.

Đầu ra nghiệp vụ gồm báo cáo doanh thu theo ngày và dự đoán xác suất khách hàng mua lại trong 30 ngày. MVP giới hạn ở dữ liệu giả lập, xử lý batch và báo cáo tổng hợp. Cloud, phiên bản runtime, SQL warehouse, dịch vụ LLM, nhà cung cấp email và địa chỉ nhận sẽ được xác định khi triển khai.

## 2. Luồng dữ liệu

```mermaid
flowchart TD
    SRC["CSV giả lập theo batch"] --> LAND["Unity Catalog Volume · landing"]
    LAND --> ING["Lakeflow Jobs · nạp và kiểm tra batch"]
    ING --> B["Bronze · Delta raw"]
    ING --> Q["Bronze · quarantine"]
    B --> NB["Notebook · PySpark / Delta"]
    B --> DBT["dbt · SQL warehouse"]
    NB --> SN["Silver · Raw Vault chính"]
    DBT --> SD["Silver · Raw Vault đối chiếu"]
    SN --> EQ["Kiểm thử dữ liệu và đối chiếu hai nhánh"]
    SD --> EQ
    EQ --> G["Gold · dbt marts từ Raw Vault chính"]
    G --> R["Snapshot báo cáo đã kiểm tra"]
    G --> F["Bảng đặc trưng khách hàng"]
    F --> TR["Huấn luyện và đánh giá · MLflow"]
    TR --> MR["Unity Catalog · model đã duyệt"]
    MR --> SC["Job chấm điểm batch"]
    F --> SC
    SC --> P["Gold · dự đoán và chỉ số theo dõi"]
    R --> AI["LLM đọc và tóm tắt snapshot"]
    AI --> V["Kiểm tra số liệu và ghi trạng thái gửi"]
    V --> E["Dịch vụ email · người nhận cố định"]
```

Hai nhánh Bronze → Silver chạy trên cùng tập đầu vào và cùng hợp đồng dữ liệu. Notebook ghi vào Silver chính, dbt ghi vào schema đối chiếu riêng. So sánh khóa, nội dung, lịch sử và số dòng sau khi chuẩn hóa metadata riêng của lượt chạy. Gold chỉ cập nhật khi các kiểm tra bắt buộc đều đạt.

## 3. Phân vùng dữ liệu

| Lớp | Vị trí trong catalog của từng môi trường | Dữ liệu và quy tắc |
| --- | --- | --- |
| Bronze | `bronze` | Volume `landing`; các bảng `raw_customers`, `raw_orders`, `raw_order_items` và `quarantine`. Lưu dữ liệu nguồn cùng tên file, batch ID và thời điểm nạp. Có thể phát lại một batch từ dữ liệu đã lưu. |
| Silver | `silver_vault`, `silver_vault_dbt` | Cùng cấu trúc Raw Vault cho hai cách transform. Hub giữ khóa nghiệp vụ, Link giữ quan hệ, Satellite lưu lịch sử thuộc tính. |
| Gold | `gold` | `daily_sales` theo ngày, `customer_features` theo khách hàng và ngày chốt, `repurchase_predictions` theo khách hàng, ngày chấm điểm và phiên bản model. |

**Data Vault.** MVP có `hub_customer`, `hub_order`, `hub_order_item`, `link_customer_order`, `link_order_order_item`, `sat_customer`, `sat_order` và `sat_order_item`. Hub dòng hàng dùng khóa nghiệp vụ ghép từ ID đơn và ID dòng. Satellite dòng hàng tham chiếu khóa băm của Hub tương ứng. Hai nhánh dùng chung quy tắc chuẩn hóa, khóa băm, hashdiff, timestamp và xử lý null. Mỗi bản ghi Vault có thời điểm nạp và nguồn. Satellite ghi thêm phiên bản khi thuộc tính thay đổi. Thứ tự lịch sử dùng thời điểm hiệu lực từ nguồn và quy tắc phân xử ổn định khi trùng timestamp.

**Bố trí vật lý.** File landing theo `source/ingest_date=YYYY-MM-DD/batch_id/`. Các bảng Delta bắt đầu không khai báo partition vì dữ liệu lab nhỏ. Dùng `ingest_date`, `business_date` và `as_of_date` để lọc ở những bảng tương ứng. Đánh giá lại cách bố trí khi có số liệu về dung lượng và truy vấn.

## 4. Môi trường và CI/CD

```mermaid
flowchart LR
    PR["Nhánh tính năng · Pull request"] --> CI["CI · pytest, dbt compile, bundle validate"]
    CI --> DEV["Dev · retail_dev"]
    CI --> MAIN["Merge vào main"]
    MAIN --> STG["Staging · retail_stg"]
    STG --> TEST["Integration, dbt build và smoke test"]
    TEST --> APPROVE["Duyệt bản phát hành"]
    APPROVE --> PROD["Prod mô phỏng · retail_prod"]
```

| Môi trường | Mục đích | Cấu hình chạy |
| --- | --- | --- |
| Dev | Phát triển và chạy fixture nhỏ | Catalog dev; chạy thủ công; email lưu bản xem trước |
| Staging | Kiểm thử tích hợp và diễn tập triển khai | Catalog staging; dữ liệu giả lập cố định; email dùng chế độ xem trước hoặc sandbox |
| Prod mô phỏng | Chạy bản phát hành đã duyệt | Catalog prod; lịch chạy và email thực chỉ bật sau khi cấu hình địa chỉ nhận |

Giả định dùng một workspace có Unity Catalog cho lab, với ba catalog, ba bundle target và cấu hình theo môi trường. Danh tính triển khai và chạy job được cấp quyền theo môi trường. CI/CD đề xuất dùng GitHub Actions và Databricks Declarative Automation Bundles để triển khai notebook, dự án dbt và Lakeflow Jobs. Staging và prod nhận cùng commit đã kiểm tra. Biến môi trường chứa tên tài nguyên, secrets được quản lý ngoài Git. Khi cần quay lui, triển khai lại bản phát hành trước và kiểm tra tính tương thích của schema; khôi phục dữ liệu là thao tác riêng.

## 5. MLOps và báo cáo AI

- **MLOps.** Chia dữ liệu theo thời gian, chỉ dùng đặc trưng có sẵn tại ngày chốt và lấy nhãn từ cửa sổ 30 ngày tiếp theo đã hoàn tất. MLflow lưu tham số, metric, phiên bản dữ liệu, commit và model signature. So sánh ứng viên với baseline theo PR-AUC trên tập kiểm thử theo thời gian. Sau khi đạt ngưỡng đã định và được duyệt, đăng ký hoặc chuyển phiên bản qua Unity Catalog Model Registry theo môi trường và gán alias `Champion` cho job inference. Ghi model version cùng kết quả, theo dõi tỷ lệ null, phân phối điểm và hiệu năng khi nhãn đến. Quay lui bằng cách trỏ alias về phiên bản đã duyệt trước đó.
- **Báo cáo AI.** Sau batch ngày thành công, tạo snapshot có kỳ báo cáo, doanh thu, số đơn và mức thay đổi so với kỳ trước. LLM đọc snapshot và viết bản tóm tắt; số liệu hiển thị lấy trực tiếp từ snapshot hoặc được đối chiếu với snapshot trước khi gửi. Job gửi đến một địa chỉ cố định từ cấu hình, lưu kỳ báo cáo, trạng thái và mã thư nếu có. Dùng khóa gửi theo kỳ và người nhận; khi trạng thái giao thư chưa rõ, đối chiếu với nhà cung cấp trước khi thử gửi lại. Khi thiếu dữ liệu, dùng trạng thái lỗi để chặn gửi. Giả định lịch mỗi ngày theo giờ Việt Nam, giờ cụ thể sẽ chốt sau.

## 6. Kiểm thử và tiêu chí nghiệm thu

| Hạng mục | Điều kiện đạt |
| --- | --- |
| Notebook | `pytest` kiểm tra chuẩn hóa, khóa băm, null, trùng và bản sửa đến muộn. Integration test chạy ghi Delta và chạy lại cùng batch mà không nhân bản dữ liệu. |
| dbt và đối chiếu | `dbt build` chạy kiểm tra khóa duy nhất, bắt buộc có giá trị, quan hệ Hub–Link–Satellite và lịch sử Satellite. Cùng fixture phải cho kết quả nghiệp vụ tương đương ở hai nhánh. Fixture gồm nạp mới, chạy lại, cập nhật và dữ liệu đến muộn. |
| Gold | Doanh thu và số đơn khớp fixture theo ngày nghiệp vụ; batch lỗi kiểm thử không xuất bản snapshot. |
| CI/CD | PR lỗi bị chặn. Một commit hợp lệ triển khai được lên staging, chạy qua smoke test rồi được phát hành lên prod mô phỏng sau khi duyệt. |
| MLOps | Tái chạy được huấn luyện từ dữ liệu đã ghi nhận, lưu metric và phiên bản. Job batch chấm điểm bằng đúng version đã duyệt. Kiểm tra cập nhật alias và quay lui. |
| Email | Báo cáo khớp kỳ và số liệu, gửi đến đúng địa chỉ cấu hình, chạy lại không phát sinh thư trùng. Kiểm thử báo cáo thiếu dữ liệu, LLM trả số sai và lỗi nhà cung cấp bằng mock hoặc sandbox. |

Triển khai theo thứ tự nạp Bronze và dựng fixture → hoàn thiện hai nhánh Silver và Gold → đưa qua CI/CD → triển khai vòng đời model batch → tích hợp AI và email.

## Tài liệu tham chiếu

- [Kiến trúc tham chiếu Databricks](https://docs.databricks.com/aws/en/lakehouse-architecture/reference)
- [Tác vụ dbt trong Lakeflow Jobs](https://docs.databricks.com/aws/en/jobs/tasks/dbt)
- [Quản lý vòng đời model trong Unity Catalog](https://docs.databricks.com/aws/en/machine-learning/manage-model-lifecycle)
- [Machine learning và MLOps trên Databricks](https://docs.databricks.com/gcp/en/getting-started/starter-journey/predictive-analytics/)
