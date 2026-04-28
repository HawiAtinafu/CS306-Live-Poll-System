import asyncio
import sys

TCP_PORT = 5055
DEFAULT_UDP_PORT = 6001


class ClientUDPProtocol(asyncio.DatagramProtocol):
    def datagram_received(self, data, addr):
        message = data.decode(errors="replace").strip()
        print(f"\n[LIVE UDP UPDATE] {message}")
        print("> ", end="", flush=True)

    def error_received(self, exc):
        print(f"UDP error: {exc}")


async def read_from_server(reader):
    try:
        while True:
            data = await reader.readline()
            if data == b"":
                print("\nConnection lost. Server closed the connection.")
                return
            print(data.decode(errors="replace").strip())
    except ConnectionResetError:
        print("\nConnection reset by server.")
    except asyncio.CancelledError:
        pass


async def user_input_loop(writer):
    loop = asyncio.get_running_loop()

    while True:
        command = await loop.run_in_executor(None, input, "> ")
        command = command.strip()

        if not command:
            continue

        writer.write((command + "\n").encode())

        try:
            await asyncio.wait_for(writer.drain(), timeout=5)
        except asyncio.TimeoutError:
            print("Request timed out while sending data.")
            continue
        except ConnectionResetError:
            print("Connection reset while sending data.")
            return

        if command.upper() == "QUIT":
            return


async def main():
    if len(sys.argv) < 2:
        print("Usage: python client.py <server_ip> [udp_port]")
        print("Example: python client.py 127.0.0.1 6001")
        return

    server_ip = sys.argv[1]
    udp_port = int(sys.argv[2]) if len(sys.argv) >= 3 else DEFAULT_UDP_PORT

    loop = asyncio.get_running_loop()

    udp_transport, _ = await loop.create_datagram_endpoint(
        lambda: ClientUDPProtocol(),
        local_addr=("0.0.0.0", udp_port),
    )

    print(f"UDP listener started on port {udp_port}")

    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(server_ip, TCP_PORT),
            timeout=5,
        )
    except ConnectionRefusedError:
        print("Could not connect. Server is not running or port is wrong.")
        udp_transport.close()
        return
    except asyncio.TimeoutError:
        print("Connection timed out. Check server IP, port forwarding, or firewall.")
        udp_transport.close()
        return
    except OSError as error:
        print(f"Network error: {error}")
        udp_transport.close()
        return

    print(f"Connected to TCP server at {server_ip}:{TCP_PORT}")
    print(f"First command should be: JOIN yourname {udp_port}")
    print("Example commands: VOTE pizza | GET_RESULTS | HELP | QUIT")

    reader_task = asyncio.create_task(read_from_server(reader))

    try:
        await user_input_loop(writer)
    finally:
        reader_task.cancel()
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass
        udp_transport.close()
        print("Client closed.")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Client stopped.")
