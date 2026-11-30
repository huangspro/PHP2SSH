
import asyncio
import threading
import queue
import paramiko
import json
import os
import sys

# ==========================================
# CONFIGURATION
# ==========================================

TCP_HOST = "10.21.148.185"
TCP_PORT = 45267

SSH_HOST = "10.21.148.185"
SSH_PORT = 22

SSH_USERNAME = "hhy"

# Set SSH_PASSWORD as an environment variable.
SSH_PASSWORD = 'hhy132435'

# Connection settings
SSH_TIMEOUT = 10
COMMAND_TIMEOUT = 60

# Thread communication queues
command_queue = queue.Queue()
result_queue = queue.Queue()
ssh_status_queue = queue.Queue()

# Shutdown event
shutdown_event = threading.Event()


# ==========================================
# THREAD 1: SSH WORKER (PERSISTENT SHELL)
# ==========================================

def ssh_worker():

    ssh = paramiko.SSHClient()

    ssh.load_system_host_keys()

    ssh.set_missing_host_key_policy(
        paramiko.RejectPolicy()
    )

    try:

        if not SSH_PASSWORD:
            raise ValueError(
                "SSH_PASSWORD environment variable is not set."
            )

        print("[SSH] Connecting to SSH server...")

        ssh.connect(
            hostname=SSH_HOST,
            port=SSH_PORT,
            username=SSH_USERNAME,
            password=SSH_PASSWORD,
            timeout=SSH_TIMEOUT,
            banner_timeout=SSH_TIMEOUT,
            auth_timeout=SSH_TIMEOUT,
            look_for_keys=False,
            allow_agent=False
        )

        # Create persistent SSH shell
        channel = ssh.invoke_shell()

        channel.settimeout(1)

        ssh_status_queue.put("CONNECTED")

        print("[SSH] Connected successfully")
        print("[SSH] Persistent shell started")

        # Process commands
        while not shutdown_event.is_set():

            try:
                item = command_queue.get(timeout=0.5)

            except queue.Empty:
                continue

            if item is None:
                break

            request_id, command = item

            print(f"[SSH] Executing: {command}")

            try:

                # Send command to persistent shell
                channel.send(command + "\n")

                import time

                time.sleep(0.5)

                output = ""

                # Collect available output
                while channel.recv_ready():

                    data = channel.recv(4096)

                    output += data.decode(
                        "utf-8",
                        errors="replace"
                    )

                result_queue.put({
                    "id": request_id,
                    "stdout": output,
                    "stderr": "",
                    "exit_status": 0
                })

                print(
                    f"[SSH] Command completed "
                    f"(request: {request_id})"
                )

            except Exception as e:

                print(f"[SSH] Command error: {e}")

                result_queue.put({
                    "id": request_id,
                    "stdout": "",
                    "stderr": str(e),
                    "exit_status": -1
                })

    except Exception as e:

        ssh_status_queue.put(f"ERROR: {e}")

        print(f"[SSH] Connection failed: {e}")

    finally:

        shutdown_event.set()

        ssh.close()

        print("[SSH] Connection closed")

# ==========================================
# THREAD 2: TCP CLIENT (ASYNCIO)
# ==========================================

async def tcp_client():

    writer = None

    try:

        # Connect to PHP TCP server
        reader, writer = await asyncio.open_connection(
            TCP_HOST,
            TCP_PORT
        )

        print("[TCP] Connected to PHP server")

        # Wait for SSH connection result
        ssh_status = await asyncio.to_thread(
            ssh_status_queue.get
        )

        if ssh_status != "CONNECTED":

            print("[SSH] Connection failed:", ssh_status)

            return

        print("[SYSTEM] TCP and SSH connections ready")

        request_id = 0

        # ======================================
        # RECEIVE COMMANDS FROM PHP
        # ======================================

        async def receive_commands():

            nonlocal request_id

            while not shutdown_event.is_set():

                data = await reader.readline()

                if not data:

                    print("[TCP] Server disconnected")

                    return

                command = data.decode(
                    "utf-8",
                    errors="replace"
                ).strip()

                if not command:
                    continue

                if command == "exit":

                    print("[TCP] Server requested exit")

                    return

                request_id += 1

                print(f"[TCP] Received: {command}")

                command_queue.put(
                    (request_id, command)
                )

        # ======================================
        # SEND SSH RESULTS TO PHP
        # ======================================

        async def send_results():

            while not shutdown_event.is_set():

                try:

                    result = await asyncio.to_thread(
                        result_queue.get,
                        True,
                        0.5
                    )

                except queue.Empty:
                    continue

                print(
                    f"[TCP] Returning result for "
                    f"request {result['id']}"
                )

                # Convert result to JSON
                response = json.dumps(result)

                # Send JSON line to PHP
                writer.write(
                    (response + "\n").encode("utf-8")
                )

                await writer.drain()

        # Run both tasks
        receive_task = asyncio.create_task(
            receive_commands()
        )

        send_task = asyncio.create_task(
            send_results()
        )

        done, pending = await asyncio.wait(
            [receive_task, send_task],
            return_when=asyncio.FIRST_COMPLETED
        )

        # Cancel remaining tasks
        for task in pending:
            task.cancel()

        await asyncio.gather(
            *pending,
            return_exceptions=True
        )

        # Check completed task exceptions
        for task in done:
            if not task.cancelled():
                exception = task.exception()
                if exception:
                    print(f"[TCP] Task error: {exception}")

    except ConnectionRefusedError:

        print("[TCP] Connection refused")

    except OSError as e:

        print(f"[TCP] Connection error: {e}")

    except Exception as e:

        print(f"[SYSTEM] Unexpected error: {e}")

    finally:

        shutdown_event.set()

        # Stop SSH worker
        command_queue.put(None)

        # Close TCP connection
        if writer is not None:

            writer.close()

            try:
                await writer.wait_closed()
            except Exception:
                pass

        print("[TCP] Connection closed")


# ==========================================
# MAIN PROGRAM
# ==========================================

if __name__ == "__main__":

    print("================================")
    print(" PHP SSH TCP CLIENT")
    print("================================")

    # Start SSH worker
    ssh_thread = threading.Thread(
        target=ssh_worker,
        name="SSH-Thread",
        daemon=True
    )

    ssh_thread.start()

    try:

        asyncio.run(tcp_client())

    except KeyboardInterrupt:

        print("\n[SYSTEM] Interrupted by user")

    finally:

        shutdown_event.set()

        command_queue.put(None)

        ssh_thread.join(timeout=5)

        print("[SYSTEM] Program terminated")
