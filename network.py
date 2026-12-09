import asyncio
import json
import logging
import time
from config import HOST, PORT, MAX_LINE_BYTES, CONNECT_TIMEOUT, errorType, PUBLIC_HOST, RECONNECT_INTERVAL, OUTBOUND_TARGET
from object_hash import calculate_objectid
from object_store import ObjectStore
from protocol import ObjectValidationError, error_msg, object_exchange_format_error, sendMessage, validate_hello, validate_message, validate_object
from dataclasses import dataclass, field
from peer_manager import PeerManager
from block_processing import BlockProcessor
from validation_adapter import ValidationAdapter
from block import meets_block_target

log = logging.getLogger(__name__)

def reject_json_constant(value: str) -> None:
    raise ValueError(f"Invalid JSON constant: {value}")

async def safe_send_error(writer, err_type, explanation):
    try:
        await asyncio.wait_for(
            error_msg(writer, err_type, explanation),
            timeout=3
        )

    except (TimeoutError, OSError):
        log.warning("Could not deliver error message to peer.")
        
def on_outgoing_done(
    address: str,
    task: asyncio.Task,
    running: dict[str, asyncio.Task]
) -> None:

    # Beendeten Task aus dem Dictionary entfernen
    if running.get(address) is task:
        running.pop(address, None)

    # Regulär abgebrochene Tasks ignorieren
    if task.cancelled():
        return

    # Unerwartete Fehler überprüfen
    try:
        task.result()
    except Exception:
        log.exception("Outgoing task failed: %s", address)


async def maintain_outgoing(
    peer_manager: PeerManager,
    listen_port: int,
    running: dict[str, asyncio.Task],
    object_store: ObjectStore
) -> None:

    # Eigene veröffentlichte Adresse nicht anwählen
    self_address = (
        f"{PUBLIC_HOST}:{listen_port}"
        if PUBLIC_HOST else None
    )

    while True:

        # Aktuell bekannte Adressen abrufen
        candidates = peer_manager.get_peers(
            limit=len(peer_manager.known_peers)
        )

        for address in candidates:

            # Maximale Verbindungszahl erreicht?
            if len(running) >= OUTBOUND_TARGET:
                break

            # Nicht mit sich selbst verbinden
            if address == self_address:
                continue

            # Doppelte Verbindungen verhindern
            if address in running:
                continue

            host, port_text = address.rsplit(":", 1)
            port = int(port_text)

            # Ausgehende Verbindung parallel starten
            task = asyncio.create_task(
                connect_to_peer(host, port, peer_manager, object_store),
                name=f"outbound:{address}"
            )

            # Task merken
            running[address] = task

            # Bei Beendigung automatisch aufräumen
            task.add_done_callback(
                lambda finished, key=address:
                    on_outgoing_done(key, finished, running)
            )

        # Vor der nächsten Überprüfung warten
        await asyncio.sleep(RECONNECT_INTERVAL)

@dataclass
class Peer:
    host: str
    port: int
    writer: asyncio.StreamWriter
    announced_tips: dict[str, asyncio.TimerHandle] = field(default_factory=dict)

    def remember_tip(self, block_id: str) -> None:
        old_timer = self.announced_tips.pop(block_id, None)
        if old_timer is not None:
            old_timer.cancel()
        self.announced_tips[block_id] = asyncio.get_running_loop().call_later(
            5, self.announced_tips.pop, block_id, None
        )

peers: dict[str, Peer] = {}   # "host:port" → Peer

async def broadcast_ihaveobject(objectid: str) -> None:
    # ihaveobject Nachricht an bestehende, sowie handshaken Verbindungen und an den Sender selbst
    async def send_to_peer(peer):
        try:
            await sendMessage(peer.writer, {"type": "ihaveobject", "objectid": objectid})
        except (OSError, TimeoutError):
            log.warning("Gossip delivery failed to %s:%s", peer.host, peer.port)
            peer.writer.close()

    # Snapshot verhindert Änderungen am Wörterbuch während await; Übertragungsfehler werden isoliert --> KI Verbesserungsvorschlag
    await asyncio.gather(*(send_to_peer(peer) for peer in list(peers.values())))



def get_block_processor(object_store: ObjectStore) -> BlockProcessor:
    """One shared processor per node, for both inbound and outbound peers."""
    processor = getattr(object_store, "block_processor", None)
    if processor is None:
        validation = ValidationAdapter(object_store, validate_object)

        async def update_tip(block_id, block):
            height = validation.block.calculate_block_height(block, object_store)
            object_store.on_valid_block(block_id, height)

        processor = BlockProcessor(
            object_store,
            broadcast_ihaveobject,
            safe_send_error,
            lambda: [peer.writer for peer in peers.values()],
            validation=validation,
            on_block_validated=update_tip,
        )
        object_store.block_processor = processor
    return processor


async def handle_ihaveobject(msg, writer, object_store: ObjectStore) -> None:
    # Wenn das Objekt nicht bekannt ist, eine getobject-Nachricht an den Peer senden
    if (not object_store.has_object(msg["objectid"])
            and not get_block_processor(object_store).is_pending_or_requested(msg["objectid"])):
        await sendMessage(writer, {"type": "getobject", "objectid": msg["objectid"]})


async def handle_getobject(msg, writer, object_store: ObjectStore) -> None:
    # Wenn das angefragte Objekt bekannt ist -> object-Nachricht an den Peer senden
    obj = object_store.get_object(msg["objectid"])
    if obj is None:
        await safe_send_error(writer, errorType.UNKNOWN_OBJ,
                              f"Requested object {msg['objectid']} is not known.")
    else:
        await sendMessage(writer, {"type": "object", "object": obj})


async def handle_object(msg, writer, object_store: ObjectStore) -> bool:
    obj = msg["object"]
    await resolve_tip_announcements(calculate_objectid(obj), obj["type"])
    return await get_block_processor(object_store).receive_object(obj, writer)

async def resolve_tip_announcements(object_id: str, object_type: str) -> None:
    mistaken = []
    for peer in peers.values():
        timer = peer.announced_tips.pop(object_id, None)
        if timer is not None:
            timer.cancel()
            if object_type != "block":
                mistaken.append(peer.writer)
    for writer in mistaken:
        await safe_send_error(writer, errorType.INV_FORM,
                              f"Announced chain tip {object_id} is a {object_type}.")
        writer.close()


async def handle_incoming(reader: asyncio.StreamReader,
                           writer: asyncio.StreamWriter,
                           peer_manager: PeerManager,
                           object_store: ObjectStore,
                           outbound_address: str | None = None) -> None:
    # Jede Verbindung hat ihre eigene Deadline und ihren eigenen Handshake-Zustand.
    deadline = time.monotonic() + 20
    hello_received = False
    answer_hello = {"type":"hello","version":"0.10.0","agent":"Alzheda"}
    getpeers = {"type": "getpeers"}
    addr = writer.get_extra_info("peername")
    peer_id = outbound_address or f"{addr[0]}:{addr[1]}"
    log.info("[+] Incoming peer: %s", peer_id)

    try:
        await sendMessage(writer, answer_hello)
        await sendMessage(writer, getpeers)
        await sendMessage(writer, {"type": "getchaintip"})
        while True:
            if not hello_received:
                remaining = max(0, deadline - time.monotonic())
                try:
                    data = await asyncio.wait_for(
                        reader.readline(),
                        timeout=remaining
                    )

                except TimeoutError:
                    await safe_send_error(
                        writer,
                        errorType.INV_HANDS,
                        "Hello not received within 20 seconds."
                    )
                    return
            else:
                # Nach dem Handshake offenbleiben, ohne dessen 20-Sekunden-Frist.
                data = await reader.readline()
            if not data:
                # b"" bedeutet normales Verbindungsende, keinen Handshake-Fehler.
                return
            if not data.endswith(b"\n"):
                    await safe_send_error(
                        writer,
                        errorType.INV_FORM,
                        "JSON string must end with new line."
                    )
                    return
            try:
                msg = json.loads(data.decode("utf-8"),
                                 parse_constant=reject_json_constant)
                log.info("Message from %s: %s", peer_id, msg)
            except (
                UnicodeDecodeError,
                json.JSONDecodeError,
                ValueError
            ) as exc:
                log.warning("Invalid JSON from %s: %s", peer_id, exc)
                await safe_send_error(
                    writer,
                    errorType.INV_FORM,
                    "Invalid JSON."
                )
                return
            if not hello_received:
                # Die Reihenfolge hängt vom Verbindungszustand ab und gehört
                # deshalb hierher. Die Formatdetails prüft nur validate_hello().
                if isinstance(msg, dict) and msg.get("type") in (
                    "getpeers", "peers", "getobject", "ihaveobject", "object",
                    "getchaintip", "chaintip", "getmempool", "mempool", "error",
                ):
                    await safe_send_error(writer, errorType.INV_HANDS, "Expected hello as first message.")
                    return
                if not await validate_hello(msg, writer):
                    # Die Fehlerantwort wurde im Validator bereits gesendet.
                    # return beendet den Handler; finally schließt die Verbindung.
                    return
                hello_received = True
                peers[peer_id] = Peer(addr[0], addr[1], writer)
                continue

            if isinstance(msg, dict) and msg.get("type") == "hello":
                await safe_send_error(writer, errorType.INV_HANDS, "Received a second hello after the handshake.")
                return
            
            if not validate_message(msg):
                explanation = object_exchange_format_error(msg) or "Invalid message format."
                await safe_send_error(writer, errorType.INV_FORM, explanation)
                return

            if msg["type"] == "getchaintip":
                await sendMessage(writer, {
                    "type": "chaintip",
                    "blockid": object_store.get_current_chain_tip(),
                })

            if msg["type"] == "chaintip":
                block_id = msg["blockid"]
                obj = object_store.get_object(block_id)
                processor = get_block_processor(object_store)
                if obj is None and block_id in processor.pending:
                    obj = processor.pending[block_id].obj
                if obj is not None and obj.get("type") != "block":
                    await safe_send_error(writer, errorType.INV_FORM,
                                          f"Chain tip {block_id} refers to a non-block object.")
                    return
                if not meets_block_target(block_id):
                    await safe_send_error(writer, errorType.INV_BLOCK_POW,
                                          f"Chain tip {block_id} does not meet the block target.")
                    return
                if obj is None:
                    peers[peer_id].remember_tip(block_id)
                    await processor.request_object(block_id, writer)

            if msg["type"] == "getpeers":
                if PUBLIC_HOST is not None:
                    my_address = f"{PUBLIC_HOST}:{PORT}"
                    known_peers = peer_manager.get_peers(limit=29,exclude=[my_address])
                    all_peers = [my_address] + known_peers
                else:
                    known_peers = peer_manager.get_peers(limit=30)
                    all_peers = known_peers

                response = {
                    "type": "peers",
                    "peers": all_peers[:30]  # Limit to 30 entries 
                }
                await sendMessage(writer, response)

            if msg["type"] == "peers":
                await peer_manager.add_and_save(msg["peers"])

            if msg["type"] == "ihaveobject":
                await handle_ihaveobject(msg, writer, object_store)

            if msg["type"] == "object":
                if not await handle_object(msg, writer, object_store):
                    return

            if msg["type"] == "getobject":
                await handle_getobject(msg, writer, object_store)

    except asyncio.IncompleteReadError:
        pass
    except ValueError as exc:
        log.warning("Invalid message size: %s", exc)

        await safe_send_error(
            writer,
            errorType.INV_FORM,
            "Message exceeds the allowed size."
        )
    except (OSError, TimeoutError) as exc:
        log.warning("Network error with %s: %s", peer_id, exc)
    finally:
        # Läuft auch bei return und Exceptions. pop(..., None) ist auch dann
        # sicher, wenn der Eintrag bereits entfernt wurde.
        if peer_id in peers and peers[peer_id].writer is writer:
            peer = peers.pop(peer_id)
            for timer in peer.announced_tips.values():
                timer.cancel()

        writer.close()
        try:
            await asyncio.wait_for(writer.wait_closed(),timeout=3)
        except (TimeoutError, OSError):
            log.warning("Could not close peer cleanly: %s", peer_id)



async def connect_to_peer(
    host: str,
    port: int,
    peer_manager: PeerManager,
    object_store: ObjectStore
) -> None:
    address = f"{host}:{port}"

    try:
        # Verbindung mit Timeout aufbauen
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port),
            timeout=CONNECT_TIMEOUT
        )

    except (TimeoutError, OSError) as exc:
        log.warning("Cannot connect to %s: %s", address, exc)

        # Nicht erreichbaren Peer vergessen
        try:
            await peer_manager.forget_and_save(address)
        except OSError:
            log.exception("Could not remove peer %s", address)

        return

    log.info("Connected to %s", address)

    try:
        # Gemeinsamen Nachrichten-Handler starten
        await handle_incoming(
            reader,
            writer,
            peer_manager,
            object_store,
            outbound_address=address
        )

    finally:
        # Bei normalem Shutdown keine Peers entfernen
        if not asyncio.current_task().cancelling():
            try:
                await peer_manager.forget_and_save(address)
            except OSError:
                log.exception("Could not remove peer %s", address)


async def main(
    listen_port: int,
    peer_manager: PeerManager,
    object_store: ObjectStore
) -> None:

    running_outbound: dict[str, asyncio.Task] = {}
    running_inbound: set[asyncio.Task] = set()

    # Eingehende Verbindungen ebenfalls verwalten
    async def accept_peer(reader, writer):
        task = asyncio.current_task()

        if task is not None:
            running_inbound.add(task)

        try:
            await handle_incoming(
                reader,
                writer,
                peer_manager,
                object_store
            )
        finally:
            if task is not None:
                running_inbound.discard(task)

    # TCP-Server starten
    server = await asyncio.start_server(
        accept_peer,
        HOST,
        listen_port,
        limit=MAX_LINE_BYTES
    )

    log.info(
        "P2P node listening on %s:%d",
        HOST,
        listen_port
    )

    # Verbindungspflege im Hintergrund starten
    manager_task = asyncio.create_task(
        maintain_outgoing(
            peer_manager,
            listen_port,
            running_outbound,
            object_store
        ),
        name="maintain-outgoing"
    )

    try:
        # Eingehende Verbindungen dauerhaft annehmen
        async with server:
            await server.serve_forever()

    finally:
        # Verbindungspflege beenden
        manager_task.cancel()

        await asyncio.gather(
            manager_task,
            return_exceptions=True
        )

        # Alle aktiven Verbindungstasks beenden
        all_tasks = (
            list(running_outbound.values())
            + list(running_inbound)
        )

        for task in all_tasks:
            task.cancel()

        if all_tasks:
            await asyncio.gather(
                *all_tasks,
                return_exceptions=True
            )

        processor = getattr(object_store, "block_processor", None)
        if processor is not None:
            await processor.close()
