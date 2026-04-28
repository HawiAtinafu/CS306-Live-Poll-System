import asyncio
import logging

TCP_HOST = "0.0.0.0"
TCP_PORT = 5055
UDP_PORT = 5056

POLL_QUESTION = "What is your favorite food?"
OPTIONS = ["pizza", "burger", "pasta"]

votes = {option: 0 for option in OPTIONS}
clients = {}  # username -> {writer, udp_addr, voted}

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(levelname)s: %(message)s",
    datefmt="%H:%M:%S",
)

udp_transport = None


def format_results(prefix="RESULTS"):
    result_text = " ".join(f"{option}={count}" for option, count in votes.items())
    return f"{prefix} {result_text}\n"


async def send_tcp(writer, message):
    writer.write(message.encode())
    await writer.drain()


async def broadcast_udp_update():
    if udp_transport is None:
        return

    message = format_results("UPDATE").strip().encode()

    for username, info in list(clients.items()):
        udp_addr = info.get("udp_addr")
        if udp_addr:
            udp_transport.sendto(message, udp_addr)
            logging.info("Sent UDP update to %s at %s", username, udp_addr)


async def handle_join(parts, writer, peername):
    if len(parts) != 3:
        await send_tcp(writer, "ERROR usage: JOIN username udp_port\n")
        return None

    username = parts[1].strip()

    try:
        udp_port = int(parts[2])
    except ValueError:
        await send_tcp(writer, "ERROR udp_port must be a number\n")
        return None

    if not username:
        await send_tcp(writer, "ERROR username cannot be empty\n")
        return None

    if username in clients:
        await send_tcp(writer, "ERROR username already taken\n")
        return None

    client_ip = peername[0]
    clients[username] = {
        "writer": writer,
        "udp_addr": (client_ip, udp_port),
        "voted": False,
    }

    await send_tcp(writer, "JOIN_OK\n")
    await send_tcp(writer, f"POLL {POLL_QUESTION} OPTIONS {','.join(OPTIONS)}\n")
    await send_tcp(writer, format_results("RESULTS"))

    logging.info("%s joined from TCP %s and UDP %s", username, peername, (client_ip, udp_port))
    return username


async def handle_vote(username, parts, writer):
    if username is None:
        await send_tcp(writer, "ERROR join first using JOIN username udp_port\n")
        return

    if len(parts) != 2:
        await send_tcp(writer, "ERROR usage: VOTE option\n")
        return

    option = parts[1].lower().strip()

    if option not in votes:
        await send_tcp(writer, f"ERROR invalid option. Valid options: {','.join(OPTIONS)}\n")
        return

    if clients[username]["voted"]:
        await send_tcp(writer, "ERROR user already voted\n")
        return

    votes[option] += 1
    clients[username]["voted"] = True

    await send_tcp(writer, "VOTE_OK\n")
    await send_tcp(writer, format_results("RESULTS"))
    logging.info("%s voted for %s", username, option)

    await broadcast_udp_update()


async def handle_client(reader, writer):
    peername = writer.get_extra_info("peername")
    username = None
    logging.info("TCP client connected from %s", peername)

    try:
        await send_tcp(writer, "WELCOME Live Poll Server\n")
        await send_tcp(writer, "Use: JOIN username udp_port\n")

        while True:
            try:
                data = await asyncio.wait_for(reader.readline(), timeout=300)
            except asyncio.TimeoutError:
                await send_tcp(writer, "ERROR timeout: closing connection\n")
                break

            if data == b"":
                logging.info("Client %s disconnected cleanly", username or peername)
                break

            message = data.decode(errors="replace").strip()
            logging.info("Received from %s: %s", username or peername, message)

            if not message:
                await send_tcp(writer, "ERROR empty command\n")
                continue

            parts = message.split()
            command = parts[0].upper()

            if command == "JOIN":
                if username is not None:
                    await send_tcp(writer, "ERROR already joined\n")
                else:
                    username = await handle_join(parts, writer, peername)

            elif command == "VOTE":
                await handle_vote(username, parts, writer)

            elif command == "GET_RESULTS":
                await send_tcp(writer, format_results("RESULTS"))

            elif command == "HELP":
                await send_tcp(writer, "COMMANDS JOIN username udp_port | VOTE option | GET_RESULTS | QUIT\n")

            elif command == "QUIT":
                await send_tcp(writer, "BYE\n")
                break

            else:
                await send_tcp(writer, "ERROR unknown command\n")

    except ConnectionResetError:
        logging.warning("Client %s reset the connection", username or peername)
    except Exception as error:
        logging.exception("Unexpected server error for %s: %s", username or peername, error)
    finally:
        if username and username in clients:
            del clients[username]
            logging.info("Removed client %s", username)

        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass


class PollUDPProtocol(asyncio.DatagramProtocol):
    def connection_made(self, transport):
        global udp_transport
        udp_transport = transport
        logging.info("UDP server ready on port %s", UDP_PORT)

    def datagram_received(self, data, addr):
        message = data.decode(errors="replace").strip()
        logging.info("UDP datagram from %s: %s", addr, message)

        # Server does not require client UDP messages for normal operation.
        # This still handles malformed/unexpected UDP safely.
        if message != "PING":
            logging.warning("Ignoring unexpected UDP message from %s", addr)
            return

        self.transport.sendto(b"PONG", addr)

    def error_received(self, exc):
        logging.warning("UDP error received: %s", exc)


async def main():
    loop = asyncio.get_running_loop()

    await loop.create_datagram_endpoint(
        lambda: PollUDPProtocol(),
        local_addr=(TCP_HOST, UDP_PORT),
    )

    server = await asyncio.start_server(handle_client, TCP_HOST, TCP_PORT)
    logging.info("TCP server ready on %s:%s", TCP_HOST, TCP_PORT)

    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logging.info("Server stopped")
