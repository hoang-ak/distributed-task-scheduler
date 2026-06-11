import socket
import json
import threading
import time

class MasterStorage:
    def __init__(self):
        self.lock = threading.Lock()
        # WorkerTable: { id: {"alive": bool, "load": int, "last_heartbeat": float, "address": (host, port)} }
        self.workers = {}
        # TaskTable: { id: {"operation": str, "input": val, "status": str, "worker": int} }
        self.tasks = {}
        self.task_queue = [] # Chứa task_id của các nhiệm vụ READY

    def add_task(self, task_id, operation, input_data):
        with self.lock:
            self.tasks[task_id] = {
                "operation": operation,
                "input": input_data,
                "status": "READY",
                "assigned_worker": None
            }
            self.task_queue.append(task_id)

# 1. THUẬT TOÁN ĐIỀU PHỐI (SCHEDULING POLICIES)
def select_worker(storage, policy="FIFO"):
    # Lọc ra danh sách các worker đang hoạt động
    alive_workers = [w_id for w_id, info in storage.workers.items() if info["alive"]]
    if not alive_workers:
        return None

    if policy == "FIFO":
        # FIFO chọn worker đầu tiên tìm thấy trong danh sách sẵn sàng
        return alive_workers[0]

    elif policy == "ROUND_ROBIN":
        if not hasattr(select_worker, "rr_index"):
            select_worker.rr_index = 0
        select_worker.rr_index %= len(alive_workers)
        worker_chosen = alive_workers[select_worker.rr_index]
        select_worker.rr_index += 1
        return worker_chosen

    elif policy == "LEAST_LOADED":
        # Chọn Worker có số lượng việc đang xử lý nhỏ nhất
        return min(alive_workers, key=lambda w_id: storage.workers[w_id]["current_load"])

# 2. THREAD 2: SCHEDULER (LUỒNG ĐIỀU PHỐI TÁC VỤ)
def scheduler_thread(storage, policy="LEAST_LOADED"):
    print(f"[*] Luồng Scheduler bắt đầu chạy với chính sách: {policy}")
    while True:
        time.sleep(0.5)
        with storage.lock:
            if not storage.task_queue:
                continue

            worker_id = select_worker(storage, policy)
            if worker_id is None:
                continue # Không có worker nào online, đợi lượt sau

            task_id = storage.task_queue.pop(0)
            task = storage.tasks[task_id]

            task["status"] = "RUNNING"
            task["assigned_worker"] = worker_id
            storage.workers[worker_id]["current_load"] += 1

            # Gửi tác vụ xuống Worker qua Socket biệt lập
            worker_address = storage.workers[worker_id]["address"]
            threading.Thread(target=send_task_to_worker, args=(worker_address, task_id, task)).start()

def send_task_to_worker(worker_address, task_id, task_info):
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.connect(worker_address)
        task_msg = {
            "type": "TASK",
            "task_id": task_id,
            "operation": task_info["operation"],
            "input": task_info["input"]
        }
        s.sendall(json.dumps(task_msg).encode('utf-8'))
        s.close()
        print(f"🚀 [Scheduler] Đã giao Task {task_id} ({task_info['operation']}) cho Worker tại {worker_address}")
    except Exception as e:
        print(f"❌ Lỗi gửi task {task_id} tới worker tại {worker_address}: {e}")

# 3. THREAD 3: HEARTBEAT MONITOR (GIÁM SÁT LỖI)
def heartbeat_monitor(storage):
    print("[*] Luồng Heartbeat Monitor bắt đầu chạy...")
    while True:
        time.sleep(1)
        with storage.lock:
            current_time = time.time()
            for worker_id, info in list(storage.workers.items()):
                # Quá 6 giây không nhận được heartbeat -> Đã sập
                if info["alive"] and (current_time - info["last_heartbeat"] > 6):
                    print(f"⚠️  [Monitor] Worker {worker_id} lỗi kết nối (Timeout)!")
                    info["alive"] = False
                    info["current_load"] = 0
                    
                    # Tìm và khôi phục các tác vụ chạy dở (Failure Recovery)
                    for t_id, task in storage.tasks.items():
                        if task["assigned_worker"] == worker_id and task["status"] == "RUNNING":
                            task["status"] = "READY"
                            task["assigned_worker"] = None
                            storage.task_queue.append(t_id)
                            print(f"🔄 [Recovery] Đã thu hồi Task {t_id} về hàng đợi READY")

# 4. THREAD 1: CONNECTION LISTENER (TIẾP NHẬN MẠNG)
def handle_worker_connection(client_socket, client_address, storage):
    try:
        raw_data = client_socket.recv(4096).decode('utf-8')
        if not raw_data:
            return
        msg = json.loads(raw_data)
        msg_type = msg.get("type")

        with storage.lock:
            if msg_type == "REGISTER":
                w_id = msg["worker_id"]
                # Cập nhật địa chỉ nhận Task của Worker (IP của worker, Port do worker khai báo)
                worker_listen_port = msg["listen_port"]
                storage.workers[w_id] = {
                    "alive": True,
                    "current_load": 0,
                    "last_heartbeat": time.time(),
                    "address": (client_address[0], worker_listen_port)
                }
                print(f"✅ [Register] Worker {w_id} đăng ký từ cổng {worker_listen_port}")

            elif msg_type == "HEARTBEAT":
                w_id = msg["worker_id"]
                if w_id in storage.workers:
                    storage.workers[w_id]["last_heartbeat"] = time.time()
                    storage.workers[w_id]["alive"] = True

            elif msg_type == "RESULT":
                t_id = msg["task_id"]
                output = msg["output"]
                if t_id in storage.tasks:
                    storage.tasks[t_id]["status"] = "COMPLETED"
                    w_id = storage.tasks[t_id]["assigned_worker"]
                    if w_id in storage.workers:
                        storage.workers[w_id]["current_load"] = max(0, storage.workers[w_id]["current_load"] - 1)
                    print(f"✨ [Result] Task {t_id} HOÀN THÀNH. Kết quả = {output}")
    except Exception as e:
        print(f"Lỗi xử lý kết nối mạng: {e}")
    finally:
        client_socket.close()

def main():
    storage = MasterStorage()
    
    # Giả lập nạp sẵn một số Task vào hệ thống theo đề bài (Ví dụ: Đếm số nguyên tố)
    storage.add_task(101, "prime", 50000)
    storage.add_task(102, "prime", 100000)
    storage.add_task(103, "monte_carlo", 1000000)
    storage.add_task(104, "prime", 80000)

    # Chạy Luồng 2 và Luồng 3
    # Bạn có thể đổi sang "FIFO" hoặc "ROUND_ROBIN" tại đây để làm thực nghiệm
    threading.Thread(target=scheduler_thread, args=(storage, "LEAST_LOADED"), daemon=True).start()
    threading.Thread(target=heartbeat_monitor, args=(storage,), daemon=True).start()

    # Khởi chạy Luồng 1 để lắng nghe các Worker kết nối đến
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.bind(("0.0.0.0", 5000)) # Lắng nghe trên cổng 5000
    server.listen(5)
    print("[*] Master Node đang lắng nghe kết nối tại cổng 5000...")

    while True:
        client_sock, client_addr = server.accept()
        threading.Thread(target=handle_worker_connection, args=(client_sock, client_addr, storage), daemon=True).start()

if __name__ == "__main__":
    main()
