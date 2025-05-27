# Hiện trạng
Trong hệ thống hiện tại đang coi 1 block <=> 1 request. Như vậy nếu user chuyển 100 blocks thì tương đương với 100 requests. Đối với user free, dù chỉ có 500 kí tự, nhưng vẫn có thể có 100 blocks nếu mỗi block chỉ có 5 kí tự.

# Vấn đề
1. Nên gửi HTTP Request cho việc chuyển đổi toàn bộ block như nào? Có nên gửi hết toàn bộ hay chỉ những block chưa được chuyển đổi?
2. Trong trường hợp có những block được gửi lên có cấu hình trùng nhau thì nên xử lý như nào?
3. Nếu user không có đủ kí tự để chuyển đổi toàn bộ các block thì nên xử lý như nào?
