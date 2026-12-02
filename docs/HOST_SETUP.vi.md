# Hướng dẫn host muse2api cho Hermes (bản sửa)

## Tính năng thêm vào

| Tính năng | Mô tả |
|---|---|
| Proxy riêng từng tài khoản | Trường `proxy` trên mỗi account. Mỗi account có browser context riêng với proxy riêng, gia hạn phiên cũng đi qua proxy đó. Hỗ trợ `http://user:pass@host:port`, `host:port:user:pass`, `socks5://host:port` (SOCKS không có user/pass). |
| Chia việc theo quota | Chiến lược `quota`: ưu tiên account còn nhiều quota tuần. Account hết quota tạm dừng đến ngày reset (không còn bị thử lại mỗi giờ). Có vòng đọc quota tự động mỗi 30 phút. |
| Hàng đợi bền | Task video và ảnh async lưu đủ dữ liệu (ảnh đầu vào lưu ở `data/task-inputs`). Restart server thì task đang chờ hoặc đang chạy được chạy lại. Số task chạy cùng lúc tự theo công suất pool. Hết account rảnh thì task chờ, không báo lỗi. Lỗi upstream được thử lại có backoff. |
| Webhook | Thêm `webhook_url` khi tạo task. Khi xong, server POST kết quả có chữ ký HMAC, tự thử lại nếu lỗi. |
| Phân quyền task | Key nào chỉ xem hoặc hủy được task của key đó (admin xem được tất cả). |
| Hủy task | `DELETE /v1/videos/{id}` và `DELETE /v1/images/generations/{id}`. |

## Cấu hình khuyên dùng (`.env`)

```env
MUSE2API_DRIVER=browser
MUSE2API_HOST=0.0.0.0
MUSE2API_PUBLIC_BASE=https://muse.domain-cua-anh.com
MUSE2API_ADMIN_KEY=<key-admin-dai>
MUSE2API_POOL_STRATEGY=quota
MUSE2API_ACCOUNT_MAX_CONCURRENCY=2
MUSE2API_POOL_ACQUIRE_TIMEOUT=300
MUSE2API_MAX_FAILOVER=3
MUSE2API_VIDEO_TIMEOUT=900
MUSE2API_MEDIA_RETENTION_DAYS=7
MUSE2API_WEBHOOK_ALLOW_PRIVATE=true   # nếu Hermes nối qua Tailscale/WireGuard
```

## Nhập tài khoản kèm proxy

Bulk import trên dashboard, mỗi dòng một tài khoản:

```
acc-01 | hatch_sess=...; hatch_native_auth_device=... | http://user:pass@1.2.3.4:8080
acc-02 | hatch_sess=...; hatch_native_auth_device=... | 5.6.7.8:3128:user:pass
```

Hoặc gọi API:

```bash
curl -X POST $HOST/admin/accounts -H "Authorization: Bearer $ADMIN" -H "Content-Type: application/json" \
  -d '{"label":"acc-01","cookies":"hatch_sess=...; hatch_native_auth_device=...","proxy":"http://user:pass@1.2.3.4:8080"}'
curl -X PATCH $HOST/admin/accounts/acc_xxx -H "Authorization: Bearer $ADMIN" -d '{"proxy":""}'  # bỏ proxy
curl -X POST  $HOST/admin/accounts/acc_xxx/proxy-check -H "Authorization: Bearer $ADMIN"   # xem IP
curl $HOST/admin/proxies -H "Authorization: Bearer $ADMIN"                                  # account nào dùng chung IP
```

Lưu ý: nên lấy cookie bằng chính IP proxy sẽ dùng, hoặc ít nhất cùng quốc gia, để Muse không thấy phiên bị đổi IP đột ngột. Dùng proxy residential hoặc ISP tĩnh, mỗi account một IP.

## Hermes gọi API

```bash
# Tạo video (ảnh khung đầu tùy chọn), nhận kết quả qua webhook
curl -X POST $HOST/v1/videos -H "Authorization: Bearer $HERMES_KEY" -H "Content-Type: application/json" \
  -d '{"prompt":"...","duration":5,"size":"9:16","image":"https://.../frame.jpg",
       "webhook_url":"https://hermes.example.com/muse-callback"}'
# -> {"id":"task_xxx","status":"queued","queue_position":3,...}

# Tạo ảnh async
curl -X POST $HOST/v1/images/generations -H "Authorization: Bearer $HERMES_KEY" -H "Content-Type: application/json" \
  -d '{"prompt":"...","image":["https://.../ref.jpg"],"async":true,"webhook_url":"https://hermes.example.com/muse-callback"}'

# Hỏi trạng thái (nếu không dùng webhook)
curl $HOST/v1/videos/task_xxx -H "Authorization: Bearer $HERMES_KEY"
```

## Kiểm tra chữ ký webhook (phía Hermes, Python)

```python
import hmac, hashlib, time

def verify(secret: str, headers: dict, raw_body: bytes) -> bool:
    ts = headers["X-Muse2API-Timestamp"]
    if abs(time.time() - int(ts)) > 600:
        return False
    expected = "v1=" + hmac.new(secret.encode(), f"{ts}.".encode() + raw_body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, headers["X-Muse2API-Signature"])
```

Lấy secret ở `GET /admin/webhook-secret`. Body webhook có dạng `{"event":"video.succeeded","task":{...}}`. Khi nhận được, tải ngay `task.result.url` (ảnh thì là `task.result.data[].url`).

## Theo dõi

- `GET /admin/status`: `accounts.capacity` (số việc chạy được cùng lúc), `accounts.out_of_quota`, và `tasks` (số task queued, running, ...).
- `GET /admin/tasks`: danh sách task, số lần chạy và trạng thái webhook.
