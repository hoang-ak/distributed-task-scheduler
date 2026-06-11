import socket
import json
import threading
import time
import sys

# 1. CÁC HÀM TÍNH TOÁN (CPU-INTENSIVE TASKS)
def compute_prime_count(n):
    count = 0
    for num in range(2, n + 1):
        is_prime = True
        for i in range(2, int(num**0.5) + 1):
            if num % i == 0:
                is_prime = False
                break
        if is_prime: count += 1
    return count

def compute_monte_carlo_pi(samples):
    import random
    inside = 0
    for _ in range(samples):
        x, y = random.random(), random.random()
        if x**2 + y**2 <= 1.0:
            inside += 1
    return (4.0 * inside) / samples

# 2. THREAD 2: HEARTBEAT SENDER (GỬI ĐỊNH KỲ 2 GIÂY)
def heartbeat_sender(master_host, master_port, worker_id):
    while True:
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.connect((master_host, master_port))
            hb_msg = {"type": "HEARTBEAT", "worker_id": worker_id}
            s.sendall(json.dumps(hb_msg).encode('utf-8'))
            s.close()
        except Exception:
            pass # Nếu Master bận hoặc chưa bật, bỏ qua lượt này để thử lại sau
        time.sleep(2)

# 3. THREAD 1: RECEIVE TASK & EXECUTE (NHẬN VÀ THỰC THI TASK)
def handle_incoming_task(client_socket, master_host, master_port):
    try:
        raw_data = client_socket.recv(4096).decode('utf-8')
        if not raw_data: return
        
        task_msg = json.loads(raw_data)
        if task_msg.get("type") == "TASK":
            task_id = task_msg["task_id"]
            operation = task_msg["operation"]
            task_input = task_msg["input"]

            print(f"📥 Đang xử lý Task {task_id}: {operation}({task_input})...")
            
            # Thực thi tính toán dựa vào loại tác vụ
            if operation == "prime":
                result = compute_prime_count(int(task_input))
            elif operation == "monte_carlo":
                result = compute_monte_carlo_pi(int(task_input))
            else:
                result = "Unknown operation"

            # Gửi trả kết quả về cho Master
            res_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            res_sock.connect((master_host, master_port))
            res_msg = {
                "type": "RESULT",
                "task_id": task_id,
                "output": str(result)
            }
            res_sock.sendall(json.dumps(res_msg).encode('utf-8'))
            res_sock.close()
            print(f"📤 Đã gửi kết quả Task {task_id} về Master.")
    except Exception as e:
        print(f"Lỗi khi xử lý tác vụ: {e}")
    finally:
        client_socket.close()

def main():
    if len(sys.argv) < 3:
        print("Sử dụng: python3 worker.py <WORKER_ID> <LISTEN_PORT>")
        sys.exit(1)

    worker_id = int(sys.argv[1])
    listen_port = int(sys.argv[2])
    
    master_host = "127.0.0.1" # Đổi thành IP thực của Master nếu chạy khác máy
    master_port = 5000

    # Bước 1: Gửi yêu cầu đăng ký (REGISTER) tới Master
    try:
        reg_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        reg_sock.connect((master_host, master_port))
        reg_msg = {
            "type": "REGISTER",
            "worker_id": worker_id,
            "listen_port": listen_port
        }
        reg_sock.sendall(json.dumps(reg_msg).encode('utf-8'))
        reg_sock.close()
        print(f" Con người / Máy ảo số {worker_id} kết nối thành công!")
    except Exception as e:
        print(f"❌ Không thể kết nối tới Master: {e}")
        sys.exit(1)

    # Bước 2: Bật luồng gửi Heartbeat ngầm
    threading.Thread(target=heartbeat_sender, args=(master_host, master_port, worker_id), daemon=True).start()

    # Bước 3: Mở cổng lắng nghe Task từ Master truyền xuống
    worker_server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    worker_server.bind(("0.0.0.0", listen_port))
    worker_server.listen(5)
    print(f"[*] Worker {worker_id} đang mở cổng {listen_port} chờ nhận Task...")

    while True:
        client_sock, _ = worker_server.accept()
        threading.Thread(target=handle_incoming_task, args=(client_sock, master_host, master_port), daemon=True).start()

if __name__ == "__main__":
    main()
