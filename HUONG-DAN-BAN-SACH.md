# Gói muse2api SẠCH cho máy mới (Hub/VPS) — đã gồm bản vá v2 + v3 + v4 + v5

## Đây là gì
Mã nguồn muse2api host v0.4.0 (gốc www222fff) **nguyên bản**, đã áp sẵn:
- **v2** — định tuyến theo năng lực (cờ image/motion/video + hàng Routing trên dashboard),
- **v3** — bền phiên + gia hạn theo hạn (keepalive theo hạn chót, lùi giãn khi lỗi, chống INVALID oan, hàng Session trên dashboard),
- **v4** — nút **Rename** sửa tiêu đề (nhãn) tài khoản ngay trên dashboard,
- **v5** — màn hình đăng nhập gọn: chỉ còn ô nhập khóa, không lộ tên phần mềm hay vị trí file khóa.

Gói **sạch tuyệt đối**: không có thư mục `data/`, không accounts.json, không
cookie, không API key, không .env — chỉ có `.env.example`.

## Kiểm chứng
205/205 test đạt **trên chính cây thư mục trong gói này**.

## Cài trên máy mới (tóm tắt — chi tiết trong docs/HOST_SETUP.vi.md)
1. Giải nén, `cp .env.example .env`, sửa đường dẫn data/profile thành TUYỆT ĐỐI.
2. Cài: `pip install -e .` (hoặc theo kit cài), đặt khóa API riêng cho máy.
3. Chạy server, mở `/dashboard`, đăng nhập bằng API key của máy, import tài khoản bằng cookie.
