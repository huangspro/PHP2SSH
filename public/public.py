
import asyncio

HOST = "0.0.0.0"
PORT = 45267


async def handle_client(reader, writer):
    addr = writer.get_extra_info("peername")
    print(f"Client connected: {addr}")

    # Receive messages from the client
    async def receive():
        while True:
            data = await reader.readline()

            # Check whether the client has disconnected
            if not data:
                print("\nClient disconnected")
                break

            msg = data.decode().strip()
            print(f"\nClient: {msg}")

            # Check whether the client requests to exit
            if msg == "exit":
                print("Client requested to exit")
                break

    # Send messages from the server terminal
    async def send():
        while True:
            msg = await asyncio.to_thread(
                input, "Server: "
            )

            writer.write((msg + "\n").encode())
            await writer.drain()

            # Exit the sending loop if the message is "exit"
            if msg == "exit":
                break

    try:
        # Run sending and receiving concurrently
        await asyncio.gather(receive(), send())

    except (ConnectionError, asyncio.CancelledError):
        pass

    finally:
        # Close the connection
        writer.close()
        await writer.wait_closed()
        print("Connection closed")


async def main():

    # Start the TCP server
    server = await asyncio.start_server(
        handle_client,
        HOST,
        PORT
    )

    print("TCP server started successfully")
    print(f"Listening on: {HOST}:{PORT}")

    # Keep the server running
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
