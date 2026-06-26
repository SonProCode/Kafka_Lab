# Chuyển Kafka KRaft sang SSL

Tài liệu này tái hiện chính xác cấu hình TLS của lab. Topology Kafka không đổi: ba broker/controller KRaft (`kafka1`, `kafka2`, `kafka3`), network, volume, replication và topic policy giữ nguyên. HAProxy cung cấp một bootstrap endpoint TCP duy nhất ở host port `19092`.

Thay đổi bảo mật là toàn bộ listener dùng `SSL`:

| Listener | Mục đích | Security protocol |
| --- | --- | --- |
| `INTERNAL` | broker-to-broker | `SSL` |
| `CONTROLLER` | KRaft controller quorum | `SSL` |
| `EXTERNAL` | producer/consumer chạy trên host | `SSL` |

`SSL` xác thực broker qua CA riêng và mã hóa lưu lượng. Cấu hình hiện tại để `ssl.client.auth=none`, nên client phải tin CA nhưng không cần client certificate. Đây là TLS server authentication, không phải mTLS. Có thể nâng tiếp lên mTLS hoặc `SASL_SSL` nếu cần xác thực danh tính/ACL của client.

## HAProxy trước Kafka

HAProxy chạy `mode tcp` và TLS passthrough: nó chỉ chuyển byte stream, không giữ private key, không giải mã SSL và không thay certificate của broker. `producer.py` và `consumer.py` chỉ dùng `bootstrap_servers=['localhost:19092']`; HAProxy round-robin kết nối bootstrap đến broker healthy.

| Endpoint | Vai trò | Backend / metadata |
| --- | --- | --- |
| `localhost:19092` | HAProxy bootstrap | round-robin `kafka1:19092`, `kafka2:29092`, `kafka3:39092` |
| `localhost:19093` | Kafka metadata endpoint | `kafka1:19092` |
| `localhost:29092` | Kafka metadata endpoint | `kafka2:29092` |
| `localhost:39092` | Kafka metadata endpoint | `kafka3:39092` |

Kafka client nhận metadata có endpoint cho từng broker. Vì vậy, sau bootstrap nó phải kết nối đúng broker leader mà metadata quảng bá; một HAProxy TCP round-robin duy nhất không thể định tuyến các request này đúng broker. Đây là cách hoạt động chuẩn của Kafka, không phải giới hạn riêng của cấu hình lab. Muốn một endpoint duy nhất cho toàn bộ traffic Kafka cần Kafka-aware proxy, không phải HAProxy L4.

## Điều kiện

- Docker Compose và Docker daemon đang chạy.
- `openssl` cài trên host. Không cần cài JDK: script tạo PKCS#12 bằng OpenSSL.
- Python dependencies của producer/consumer đã có, gồm `kafka-python`.

## 1. Tạo mật khẩu store và chứng chỉ

Tại thư mục gốc của repo, tạo `.env`. Không commit file này:

```bash
openssl rand -base64 36
```

Dùng chuỗi vừa sinh để tạo đúng một dòng trong `.env` (không để dấu cách quanh `=`):

```dotenv
KAFKA_SSL_STORE_PASSWORD=<chuoi-ngau-nhien>
```

Nạp biến rồi chạy script tạo CA cục bộ, ba server certificate và các PKCS#12 store:

```bash
set -a
source .env
set +a
./scripts/generate-ssl-certs.sh
```

Script tạo CA ở `certs/ca/ca.crt`; mỗi broker có keystore riêng; `certs/kafka/kafka.truststore.p12` chứa CA mà tất cả broker tin cậy. Certificate của mỗi broker có SAN tương ứng (`kafka1`, `kafka2`, `kafka3`) và `localhost`, vì vậy hostname verification vẫn hoạt động cho cả Docker network và host client. Private key, certificate và store đều bị `.gitignore` loại trừ.

## 2. Khởi động lại cluster

Sự thay đổi listener không tương thích với cluster đang chạy plaintext. Với lab hiện có, dừng và xoá volume dữ liệu cũ trước khi khởi động SSL. Lệnh này xoá dữ liệu Kafka local; không dùng cho môi trường cần giữ dữ liệu.

```bash
docker compose down -v
docker compose up -d
docker compose ps
```

Đợi cả ba broker và `kafka-haproxy` có trạng thái `running`, sau đó kiểm tra log không có lỗi TLS/quorum:

```bash
docker compose logs kafka1 kafka2 kafka3 | rg -i 'ssl|error|fatal|started'
docker compose logs haproxy
```

## 3. Tạo topic và kiểm chứng TLS

Auto-create topic đang tắt, nên tạo `demo-topic` một lần bằng broker container:

```bash
docker compose exec kafka1 kafka-topics \
  --bootstrap-server kafka1:9094 \
  --command-config /etc/kafka/secrets/client-ssl.properties \
  --create --if-not-exists --topic demo-topic --partitions 3 --replication-factor 3
```

Tạo file client config dùng tạm bên trong mount `certs/kafka` trước khi chạy lệnh trên:

```bash
cat > certs/kafka/client-ssl.properties <<'EOF'
security.protocol=SSL
ssl.truststore.type=PKCS12
ssl.truststore.location=/etc/kafka/secrets/kafka.truststore.p12
ssl.truststore.password=<mat-khau-trong-.env>
ssl.endpoint.identification.algorithm=https
EOF
```

Thay `<mat-khau-trong-.env>` bằng giá trị thật, rồi xóa file này sau kiểm thử vì có mật khẩu:

```bash
rm certs/kafka/client-ssl.properties
python3 producer.py
python3 consumer.py
```

Hai Python client chỉ bootstrap vào HAProxy; sau đó Kafka metadata tự điều hướng đến broker. Chúng đã khai báo `security_protocol='SSL'`, CA file `certs/ca/ca.crt` và hostname verification. Nếu dùng client khác, các điều kiện tối thiểu tương đương là `security.protocol=SSL`, trust CA này, và không tắt hostname verification.

## Kiểm tra cấu hình và lỗi thường gặp

```bash
docker compose config >/dev/null
openssl s_client -connect localhost:19092 -CAfile certs/ca/ca.crt -verify_return_error </dev/null
docker compose exec haproxy haproxy -c -f /usr/local/etc/haproxy/haproxy.cfg
```

Kết quả `openssl` phải có `Verify return code: 0 (ok)`. Nếu Docker báo thiếu biến, kiểm tra `.env` nằm cạnh `docker-compose.yml` và có `KAFKA_SSL_STORE_PASSWORD`. Nếu client báo `CERTIFICATE_VERIFY_FAILED`, hãy tạo lại cert bằng script và chắc chắn chạy client từ thư mục gốc repo. Nếu quorum không lên sau khi đã từng chạy plaintext, dùng `docker compose down -v` như bước 2 để xóa metadata KRaft cũ.

## Lưu ý vận hành

- Không commit `.env`, `certs/ca/*`, hoặc `certs/kafka/*`.
- Khi certificate hết hạn hoặc nghi ngờ lộ private key: dừng cluster, xoá riêng các file sinh trong `certs/`, sinh CA/certificate mới, rồi khởi động lại. Đây là certificate rotation cho lab.
- `SSL` chỉ mã hóa và xác thực broker. Muốn phân quyền từng user/topic, bước tiếp theo hợp lý là `SASL_SSL` kết hợp ACL; không đổi sang `PLAINTEXT` hoặc `SASL_PLAINTEXT` vì hai protocol đó không mã hóa lưu lượng.
