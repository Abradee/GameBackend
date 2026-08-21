import socket
import struct
import threading
import math
import pygame
import time
import sys

# Protocol Constants
TCP_PORT = 27015
UDP_PORT = 27016

# 33 bytes: u8, u32, 7x f32
FMT_MOVEMENT = "<BIfffffff"  
FMT_ACTION = "<BIH"        # 7 bytes: u8, u32, u16
FMT_DISCONNECT = "<BI"     # 5 bytes: u8, u32

OPCODE_MOVEMENT = 1
OPCODE_ACTION = 2
OPCODE_DISCONNECT = 3

# Window Settings
WIDTH, HEIGHT = 800, 600
FPS = 360

def pack_movement(player_id: int, x: float, y: float, z: float, pitch: float, yaw: float, velocity: float, health: float) -> bytes:
    return struct.pack(FMT_MOVEMENT, OPCODE_MOVEMENT, player_id, x, y, z, pitch, yaw, velocity, health)

def pack_action(player_id: int, action_id: int) -> bytes:
    return struct.pack(FMT_ACTION, OPCODE_ACTION, player_id, action_id)

def unpack_movement(data: bytes):
    if len(data) != 33:
        return None
    opcode, player_id, x, y, z, pitch, yaw, velocity, health = struct.unpack(FMT_MOVEMENT, data)
    if opcode != OPCODE_MOVEMENT:
        return None
    return {
        "player_id": player_id,
        "x": x, "y": y, "z": z,
        "pitch": pitch, "yaw": yaw,
        "velocity": velocity,
        "health": health
    }

def unpack_action(data: bytes):
    if len(data) != 7:
        return None
    opcode, player_id, action_id = struct.unpack(FMT_ACTION, data)
    if opcode != OPCODE_ACTION:
        return None
    return {
        "player_id": player_id,
        "action_id": action_id
    }

def unpack_disconnect(data: bytes):
    if len(data) != 5:
        return None
    opcode, player_id = struct.unpack(FMT_DISCONNECT, data)
    if opcode != OPCODE_DISCONNECT:
        return None
    return {
        "player_id": player_id
    }

def main():
    #ip = "127.0.0.1" # comment this out if you are NOT on the same machine as the server
    ip = input("enter the ip: ").strip() # comment this out if you are ON the same machine as the server
    my_id = int(input("Enter your player ID (numeric u32, e.g. any four digit num): ").strip())

    # --- Network Setup ---
    print(f"[*] Connecting to Server {ip}...")
    
    tcp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    tcp_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    
    try:
        tcp_sock.connect((ip, TCP_PORT))
        print(f"[TCP] Connected to {ip}:{TCP_PORT}")
    except ConnectionRefusedError:
        print("[!] Connection refused. Is the server running?")
        return

    udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp_sock.bind(("", 0))

    initial_pkt = pack_movement(my_id, 400.0, 300.0, 0.0, 0.0, 0.0, 0.0, 100.0)
    udp_sock.sendto(initial_pkt, (ip, UDP_PORT))
    print(f"[UDP] Sent initial bind packet to {ip}:{UDP_PORT}")

    other_players = {}
    lock = threading.Lock()
    
    # Dictionary to safely share ping data between threads
    client_stats = {"ping": 0}

    # Ping Monitor Thread (Tests connection time to estimate latency)
    def ping_monitor():
        while True:
            try:
                start_time = time.time()
                # Create a temporary socket just to measure the TCP handshake time
                ping_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                ping_sock.settimeout(2.0)
                ping_sock.connect((ip, TCP_PORT))
                ping_sock.close()
                client_stats["ping"] = int((time.time() - start_time) * 1000)
            except Exception:
                client_stats["ping"] = 999  # 999ms means connection failed/timed out
            time.sleep(2.0)  # Update ping every 2 seconds

    def udp_listener():
        while True:
            try:
                data, _ = udp_sock.recvfrom(1024)
                parsed = unpack_movement(data)
                if parsed and parsed["player_id"] != my_id:
                    with lock:
                        p_id = parsed["player_id"]
                        if p_id not in other_players:
                            print(f"[UDP] Discovered new player: {p_id}")
                            other_players[p_id] = {"action_timer": 0}
                        other_players[p_id].update({
                            "x": parsed["x"],
                            "y": parsed["y"],
                            "yaw": parsed["yaw"],
                            "health": parsed["health"]
                        })
            except Exception as e:
                print(f"[UDP] Listener stopped: {e}")
                break

    def tcp_listener():
        def recv_exact(amount):
            data = b""
            while len(data) < amount:
                chunk = tcp_sock.recv(amount - len(data))
                if not chunk:
                    raise ConnectionError("Server closed TCP connection")
                data += chunk
            return data

        while True:
            try:
                # 1. Read the opcode first (1 byte)
                opcode_byte = recv_exact(1)
                opcode = opcode_byte[0]

                # 2. Handle Action Packet (Opcode 2 -> remaining 6 bytes)
                if opcode == OPCODE_ACTION:
                    rest_of_packet = recv_exact(6)
                    parsed = unpack_action(opcode_byte + rest_of_packet)
                    
                    if parsed and parsed["player_id"] != my_id:
                        if parsed["action_id"] == 1:
                            with lock:
                                p_id = parsed["player_id"]
                                if p_id not in other_players:
                                    other_players[p_id] = {"x": -100, "y": -100, "yaw": 0, "health": 100.0}
                                other_players[p_id]["action_timer"] = 10 

                # 3. Handle Disconnect Packet (Opcode 3 -> remaining 4 bytes)
                elif opcode == OPCODE_DISCONNECT:
                    rest_of_packet = recv_exact(4)
                    parsed = unpack_disconnect(opcode_byte + rest_of_packet)
                    
                    if parsed:
                        p_id = parsed["player_id"]
                        with lock:
                            if p_id in other_players:
                                del other_players[p_id]
                                print(f"[TCP] Player {p_id} disconnected and was removed.")

                else:
                    print(f"[TCP] Warning: Received unknown opcode: {opcode}")

            except Exception as e:
                print(f"[TCP] Listener stopped: {e}. You have likely been kicked or the server closed.")
                pygame.event.post(pygame.event.Event(pygame.QUIT))
                break

    # Start all threads
    threading.Thread(target=udp_listener, daemon=True).start()
    threading.Thread(target=tcp_listener, daemon=True).start()
    threading.Thread(target=ping_monitor, daemon=True).start()

    # --- Pygame Setup ---
    pygame.init()
    pygame.font.init()
    screen = pygame.display.set_mode((WIDTH, HEIGHT))
    pygame.display.set_caption(f"BirdProto Client - ID: {my_id}")
    clock = pygame.time.Clock()
    
    # Setup font for our UI
    ui_font = pygame.font.SysFont("Arial", 16, bold=True)

    # Local Player State
    pos_x, pos_y = 400.0, 300.0
    speed = 200.0
    yaw = 0.0
    pitch = 0.0
    local_health = 100.0
    action_flash_timer = 0  

    print("[*] Game started. Use WASD to move, Mouse to look, Left Click to shoot.")
    print("[!] DEBUG: Press 'K' to send invalid health to test the server kick feature.")

    running = True
    while running:
        dt = clock.tick(FPS) / 1000.0  

        # 1. Event Handling
        for event in pygame.event.get():
            if event.type == pygame.QUIT:
                running = False
            elif event.type == pygame.MOUSEBUTTONDOWN:
                if event.button == 1:
                    try:
                        action_pkt = pack_action(my_id, action_id=1)
                        tcp_sock.sendall(action_pkt)
                        action_flash_timer = 10 
                    except OSError:
                        pass
            elif event.type == pygame.KEYDOWN:
                if event.key == pygame.K_k:
                    print("[Debug] Attempting to set health to -23.0 (Server should kick us!)")
                    local_health = -23.0

        # 2. Input Processing
        keys = pygame.key.get_pressed()
        move_x, move_y = 0.0, 0.0
        if keys[pygame.K_w]: move_y -= 1.0
        if keys[pygame.K_s]: move_y += 1.0
        if keys[pygame.K_a]: move_x -= 1.0
        if keys[pygame.K_d]: move_x += 1.0

        mag = math.hypot(move_x, move_y)
        velocity = 0.0
        if mag > 0:
            move_x /= mag
            move_y /= mag
            pos_x += move_x * speed * dt
            pos_y += move_y * speed * dt
            velocity = speed

        pos_x = max(10, min(WIDTH - 10, pos_x))
        pos_y = max(10, min(HEIGHT - 10, pos_y))

        mouse_x, mouse_y = pygame.mouse.get_pos()
        dx = mouse_x - pos_x
        dy = mouse_y - pos_y
        yaw = math.atan2(dy, dx)
        pitch = min(1.0, max(-1.0, dy / HEIGHT)) 

        # 3. Transmit Movement Update
        try:
            move_pkt = pack_movement(my_id, pos_x, pos_y, 0.0, pitch, yaw, velocity, local_health)
            udp_sock.sendto(move_pkt, (ip, UDP_PORT))
        except OSError:
            pass 

        # 4. Rendering
        screen.fill((30, 30, 35)) 

        # Draw Remote Players
        with lock:
            for p_id, p_data in list(other_players.items()):
                px, py = p_data.get("x", 0), p_data.get("y", 0)
                pyaw = p_data.get("yaw", 0)
                phealth = p_data.get("health", 100.0)

                pygame.draw.circle(screen, (220, 70, 70), (int(px), int(py)), 15)

                health_ratio = max(0.0, min(1.0, phealth / 100.0))
                pygame.draw.rect(screen, (255, 0, 0), (px - 15, py - 25, 30, 5))
                pygame.draw.rect(screen, (0, 255, 0), (px - 15, py - 25, 30 * health_ratio, 5))

                dir_x = px + math.cos(pyaw) * 25
                dir_y = py + math.sin(pyaw) * 25
                pygame.draw.line(screen, (255, 255, 255), (px, py), (dir_x, dir_y), 2)

                r_action_timer = p_data.get("action_timer", 0)
                if r_action_timer > 0:
                    shoot_target_x = px + math.cos(pyaw) * 600
                    shoot_target_y = py + math.sin(pyaw) * 600
                    pygame.draw.line(screen, (255, 100, 100), (px, py), (shoot_target_x, shoot_target_y), 4)
                    p_data["action_timer"] = r_action_timer - 1

        # Draw Local Player
        pygame.draw.circle(screen, (70, 180, 240), (int(pos_x), int(pos_y)), 15)
        
        health_ratio = max(0.0, min(1.0, local_health / 100.0))
        pygame.draw.rect(screen, (255, 0, 0), (pos_x - 15, pos_y - 25, 30, 5))
        pygame.draw.rect(screen, (0, 255, 0), (pos_x - 15, pos_y - 25, 30 * health_ratio, 5))

        dir_x = pos_x + math.cos(yaw) * 25
        dir_y = pos_y + math.sin(yaw) * 25
        pygame.draw.line(screen, (255, 255, 255), (pos_x, pos_y), (dir_x, dir_y), 3)

        if action_flash_timer > 0:
            shoot_target_x = pos_x + math.cos(yaw) * 600
            shoot_target_y = pos_y + math.sin(yaw) * 600
            pygame.draw.line(screen, (255, 230, 100), (pos_x, pos_y), (shoot_target_x, shoot_target_y), 4)
            action_flash_timer -= 1

        # UI Rendering (FPS & Ping)
        current_fps = int(clock.get_fps())
        current_ping = client_stats["ping"]
        
        # Pick ping color (Green = Good, Yellow = Okay, Red = Bad)
        ping_color = (0, 255, 0)
        if current_ping > 150:
            ping_color = (255, 0, 0)
        elif current_ping > 80:
            ping_color = (255, 255, 0)

        fps_surface = ui_font.render(f"FPS: {current_fps}", True, (255, 255, 255))
        ping_surface = ui_font.render(f"Ping: {current_ping} ms", True, ping_color)

        screen.blit(fps_surface, (10, 10))
        screen.blit(ping_surface, (10, 30))

        pygame.display.flip()

    # Cleanup
    print("[*] Shutting down...")
    tcp_sock.close()
    udp_sock.close()
    pygame.quit()
    sys.exit(0)

if __name__ == "__main__":
    main()