"""Support for AVPro AV-MX-nn matrix switches."""
from __future__ import annotations
from typing import List, Callable

import logging
import re

import aiohttp
import asyncio
import json

from .const import (
    DEFAULT_PORT,
    TRANSPORT_TELNET,
    TRANSPORT_WEBSOCKET,
    TELNET_POLL_INTERVAL,
    TELNET_PROBE_TIMEOUT,
    WS_STATE_CONNECTED,
    WS_STATE_DISCONNECTED,
    WS_STATE_STARTING,
    WS_STATE_STOPPED,
    WS_MAX_FAILED_ATTEMPTS,
)

LOGGER = logging.getLogger(__package__)

RE_OUT_ROUTE = re.compile(r"^OUT(\d+)\s+[VA]S\s+IN(\d+)$", re.IGNORECASE)
RE_IN_LINE = re.compile(r"^IN(\d+)\s", re.IGNORECASE)
RE_MAC = re.compile(r"([0-9A-F]{2}(?:[:-][0-9A-F]{2}){5})", re.IGNORECASE)


class Controller:
    """Controller for talking to the AVPro Matrix switch.

    Two ways of talking to the matrix are supported:

    * websocket: the original AC-MX-nn web firmware exposes a JSON status page at
      ``/do?cmd=status`` and a websocket bridge to the command port at ``/ws/uart``.
    * telnet: newer models such as the AC-MX-42X are driven over the plain ASCII
      protocol on TCP port 23 (the same ``SET OUTx VS INy`` command set). This is
      used whenever the web endpoints are missing or do not behave as expected.
    """

    def __init__(self, host: str, session: aiohttp.ClientSession, port: int = DEFAULT_PORT) -> None:
        """Init."""
        self._ws_client = None
        self._telnet_writer: asyncio.StreamWriter | None = None
        self._host = host
        self._session = session
        self._wsState = WS_STATE_STOPPED
        self._wsFailedAttempts = 0
        self._wsTask = None
        self._name = ""
        self._mac = ""
        self._serial = ""
        self._model = ""
        self._version = ""
        self._port = port
        self._transport = TRANSPORT_WEBSOCKET
        self._matrixAudio = False
        self._inputs = []
        self._cleanInputs = []
        self._inputSignals = []
        self._vOutputs = []
        self._aOutputs = []
        self._subscribers = []
        self._pending_requests = []

    # ------------------------------------------------------------------ discovery

    async def async_check_connection(self, connect: bool = False) -> bool:
        LOGGER.debug(f"Testing connection to {self._host}.")

        http_ok = await self._async_read_http_status()

        if not http_ok or not self._vOutputs:
            # Either there is no JSON status page (e.g. AC-MX-42X) or it did not
            # describe the ports. Talk to the command port directly instead.
            if not await self._async_probe_telnet():
                LOGGER.warning(f"Could not reach matrix at {self._host} over HTTP or telnet port {self._port}.")
                return False
            self._transport = TRANSPORT_TELNET

        if not self._name:
            self._name = self._model or f"AVPro matrix {self._host}"

        LOGGER.info(
            f"Found matrix switch named '{self._name}' of model '{self._model}' with mac address '{self._mac}' "
            f"and serial number '{self._serial}' on {self._host}:{self._port} using {self._transport}."
        )
        LOGGER.debug(f" in: {self._inputs}")
        LOGGER.debug(f"out: {self._vOutputs}")
        LOGGER.debug(f"out: {self._aOutputs}")

        if connect:
            self._wsTask = asyncio.create_task(self.async_ws_connect())

        LOGGER.debug("async_check_connections succeeded.")
        return True

    async def _async_read_http_status(self) -> bool:
        """Read device info and port names from the JSON status page, if there is one."""
        try:
            url = f"http://{self._host}/do?cmd=status"
            async with asyncio.timeout(10):
                response = await self._session.get(url)
                # Some firmwares do not send an application/json content type.
                text = await response.text()

            data = json.loads(text)
            info = data["info"]
        except Exception as error:  # pylint: disable=broad-except
            LOGGER.info(f"No JSON status page on {self._host} ({type(error).__name__}), will try telnet.")
            return False

        self._name = info.get("name", "") or ""
        self._mac = info.get("mac", "") or ""
        self._model = info.get("modelname", "") or ""
        self._version = info.get("softver", "") or ""
        self._serial = info.get("serialnumber", "") or ""
        try:
            self._port = int(info.get("rs232telnetport", self._port))
        except (TypeError, ValueError):
            pass

        try:
            portalias = info["portalias"]
            if isinstance(portalias, str):
                portalias = json.loads(portalias)

            self._set_inputs([item["id"] for item in portalias["inputsID"]])
            self._vOutputs = [item["id"] for item in portalias["outputsVideoID"]]
            self._aOutputs = [item["id"] for item in portalias.get("outputsAudioID", [])]
        except Exception as error:  # pylint: disable=broad-except
            LOGGER.info(f"Status page on {self._host} has no usable port names ({type(error).__name__}).")
            self._vOutputs = []
            self._aOutputs = []

        return True

    async def _async_probe_telnet(self) -> bool:
        """Discover the number of inputs and outputs over the telnet command port."""
        LOGGER.debug(f"Probing {self._host}:{self._port} over telnet.")
        try:
            async with asyncio.timeout(TELNET_PROBE_TIMEOUT + 5):
                reader, writer = await asyncio.open_connection(self._host, self._port)
        except (OSError, asyncio.TimeoutError) as error:
            LOGGER.debug(f"Telnet connect to {self._host}:{self._port} failed: {error!r}")
            return False

        lines: list[str] = []
        try:
            for cmd in ("GET OUT0 VS", "GET IN0 SIG STA", "GET MAC"):
                writer.write(f"{cmd}\r\n".encode("ascii"))
            await writer.drain()

            buffer = ""
            loop = asyncio.get_running_loop()
            deadline = loop.time() + TELNET_PROBE_TIMEOUT
            while (remaining := deadline - loop.time()) > 0:
                try:
                    chunk = await asyncio.wait_for(reader.read(1024), remaining)
                except asyncio.TimeoutError:
                    break
                if not chunk:
                    break
                buffer += chunk.decode("ascii", errors="ignore")
                *complete, buffer = re.split(r"\r\n|\r|\n", buffer)
                lines.extend(line.strip() for line in complete if line.strip())
            if buffer.strip():
                lines.append(buffer.strip())
        except OSError as error:
            LOGGER.debug(f"Telnet probe of {self._host} failed: {error!r}")
            return False
        finally:
            writer.close()

        LOGGER.debug(f"Telnet probe replies: {lines}")

        max_out = 0
        max_in = 0
        for line in lines:
            if m := RE_OUT_ROUTE.match(line):
                max_out = max(max_out, int(m.group(1)))
                max_in = max(max_in, int(m.group(2)))
            elif m := RE_IN_LINE.match(line):
                max_in = max(max_in, int(m.group(1)))
            if "MAC" in line.upper() and (m := RE_MAC.search(line)):
                self._mac = m.group(1).upper().replace("-", ":")

        if max_out == 0:
            LOGGER.warning(f"{self._host}:{self._port} answered but did not report any output routes: {lines}")
            return False

        if max_in == 0:
            max_in = 4

        # Keep names from the status page if we got them, otherwise use generic ones.
        if len(self._inputs) < max_in:
            self._set_inputs([f"Input {i}" for i in range(1, max_in + 1)])
        self._vOutputs = [f"Output {i}" for i in range(1, max_out + 1)]
        self._aOutputs = []

        if not self._model:
            self._model = "AC-MX"

        return True

    def _set_inputs(self, names: List[str]) -> None:
        self._inputs = list(names)
        self._inputSignals = [0] * len(self._inputs)  # assume no signal, we'll ask
        self._cleanInputs = [n for n in self._inputs if n.strip() and n[0] != "."]

    # ------------------------------------------------------------------ connection

    async def async_ws_connect(self):
        """Keep a persistent connection to the matrix and act on events."""
        try:
            LOGGER.debug(f"Connecting to matrix using {self._transport}")

            self._wsFailedAttempts = 0
            self._wsState = WS_STATE_STARTING

            while self._wsState != WS_STATE_STOPPED:
                if self._transport == TRANSPORT_TELNET:
                    await self.async_telnet_run()
                else:
                    await self.async_ws_run()

        except asyncio.CancelledError:
            self._wsState = WS_STATE_STOPPED

        self._ws_client = None
        self._telnet_writer = None

    async def async_ws_close(self):
        """Close the listening connection."""
        if self._wsTask is not None:
            LOGGER.debug("Closing connection")
            self._wsState = WS_STATE_STOPPED
            self._wsTask.cancel()
            self._wsTask = None
            self._ws_client = None
            if self._telnet_writer is not None:
                self._telnet_writer.close()
                self._telnet_writer = None

    def _notify(self, data: str) -> None:
        for sub in self._subscribers:
            sub(data)

    async def _async_connected(self, send) -> None:
        self._wsState = WS_STATE_CONNECTED
        self._wsFailedAttempts = 0
        self._notify(WS_STATE_CONNECTED)

        if self._pending_requests:
            requests = self._pending_requests
            self._pending_requests = []
            for req in requests:
                await send(req)

    async def _async_retry_later(self, error: Exception) -> None:
        self._ws_client = None
        self._telnet_writer = None
        if self._wsFailedAttempts >= WS_MAX_FAILED_ATTEMPTS:
            self._wsState = WS_STATE_STOPPED
            LOGGER.error(f"Too many connection errors talking to {self._host}, giving up.")
        elif self._wsState != WS_STATE_STOPPED:
            retry_delay = min(2 ** self._wsFailedAttempts * 15, 300)
            self._wsFailedAttempts += 1
            LOGGER.error(f"Connection to {self._host} failed, retrying in {retry_delay}s: {error!r}.")
            self._wsState = WS_STATE_DISCONNECTED
            self._notify(WS_STATE_DISCONNECTED)
            await asyncio.sleep(retry_delay)

    async def async_ws_run(self):

        try:
            if self._session.closed:
                self._wsState = WS_STATE_STOPPED
                self._ws_client = None
                LOGGER.info(f"Websocket connect abandoned: Client is closed. We must be shutting down.")
                return

            self._notify(WS_STATE_DISCONNECTED)

            url = f"ws://{self._host}/ws/uart"
            LOGGER.debug(f"Connecting to {url}")

            async with self._session.ws_connect(url, heartbeat=15, ssl=False) as ws_client:
                self._ws_client = ws_client
                LOGGER.info(f"Connected to {url}")
                await self._async_connected(ws_client.send_str)

                async for message in ws_client:
                    if self._wsState == WS_STATE_STOPPED:
                        break

                    if message.type == aiohttp.WSMsgType.TEXT:
                        self._handle_line(message.data)

                    elif message.type == aiohttp.WSMsgType.CLOSED:
                        LOGGER.warning("AIOHTTP websocket connection closed")
                        break

                    elif message.type == aiohttp.WSMsgType.ERROR:
                        LOGGER.error("AIOHTTP websocket error")
                        break

            self._ws_client = None

        except aiohttp.WSServerHandshakeError as error:
            # The web server does not offer the websocket bridge (e.g. AC-MX-42X).
            LOGGER.warning(
                f"Websocket not available on {self._host} (HTTP {error.status}), switching to telnet port {self._port}."
            )
            self._ws_client = None
            self._transport = TRANSPORT_TELNET

        except aiohttp.ClientResponseError as error:
            if error.status == 401:
                LOGGER.error(f"Credentials rejected: {type(error)=}.")
            else:
                LOGGER.error(f"Unexpected response received: {type(error)=}.")

            self._wsState = WS_STATE_STOPPED
            self._ws_client = None

        except (aiohttp.ClientConnectionError, asyncio.TimeoutError) as error:
            await self._async_retry_later(error)

        except Exception as error:  # pylint: disable=broad-except
            if self._wsState != WS_STATE_STOPPED:
                LOGGER.exception(f"Unexpected exception occurred: {type(error)=}.")
                self._wsState = WS_STATE_STOPPED
                self._ws_client = None
                await asyncio.sleep(5)

    async def async_telnet_run(self):
        """Talk to the matrix over its plain TCP command port."""
        poll_task = None
        try:
            self._notify(WS_STATE_DISCONNECTED)
            LOGGER.debug(f"Connecting to telnet {self._host}:{self._port}")

            async with asyncio.timeout(15):
                reader, writer = await asyncio.open_connection(self._host, self._port)

            self._telnet_writer = writer
            LOGGER.info(f"Connected to telnet {self._host}:{self._port}")

            async def send(data: str):
                writer.write(data.encode("ascii"))
                await writer.drain()

            await self._async_connected(send)

            # Some devices do not push state that we did not ask for, and a TCP
            # connection can die silently, so poll the routes now and then.
            poll_task = asyncio.create_task(self._async_telnet_poll())

            buffer = ""
            while self._wsState != WS_STATE_STOPPED:
                chunk = await reader.read(1024)
                if not chunk:
                    raise ConnectionResetError("connection closed by matrix")
                buffer += chunk.decode("ascii", errors="ignore")
                *complete, buffer = re.split(r"\r\n|\r|\n", buffer)
                for line in complete:
                    self._handle_line(line)

        except (OSError, asyncio.TimeoutError) as error:
            await self._async_retry_later(error)

        except asyncio.CancelledError:
            raise

        except Exception as error:  # pylint: disable=broad-except
            if self._wsState != WS_STATE_STOPPED:
                LOGGER.exception(f"Unexpected exception occurred: {type(error)=}.")
                await self._async_retry_later(error)

        finally:
            if poll_task is not None:
                poll_task.cancel()
            if self._telnet_writer is not None:
                self._telnet_writer.close()
                self._telnet_writer = None

    async def _async_telnet_poll(self):
        while True:
            await asyncio.sleep(TELNET_POLL_INTERVAL)
            await self.async_send("GET OUT0 VS")

    def _handle_line(self, raw: str) -> None:
        data = raw.strip()
        if not data:
            return
        #LOGGER.debug(f"<--{data}")

        if data == "EXAMX MODE2":
            LOGGER.info("MatrixAudio = True")
            self._matrixAudio = True
        elif data[0:5] == "EXAMX":
            LOGGER.info("MatrixAudio = False")
            self._matrixAudio = False
        elif " SIG STA " in data:  # INx SIG STA [0|1]
            try:
                splits = data.split(' ')
                index = int(splits[0][2:])
                value = int(splits[3])
                if 1 <= index <= len(self._inputSignals):
                    self._inputSignals[index-1] = value
            except (ValueError, IndexError):
                pass

        self._notify(data)

    # ------------------------------------------------------------------ commands

    async def async_get_status(self):
        await self.async_send("GET STA")
        if self._transport == TRANSPORT_TELNET:
            # Not every model reports the routes as part of GET STA.
            await self.async_send("GET OUT0 VS")
            await self.async_send("GET OUT0 STREAM")
        for index, status in enumerate(self._inputSignals):
            await self.async_send(f"GET IN{index+1} SIG STA")

    async def async_send(self, data: str):
        LOGGER.debug(f"-->{data}")
        payload = f"\r\n{data}\r\n"
        try:
            if self._ws_client is not None:
                await self._ws_client.send_str(payload)
                return
            if self._telnet_writer is not None:
                self._telnet_writer.write(payload.encode("ascii"))
                await self._telnet_writer.drain()
                return
        except (OSError, aiohttp.ClientError) as error:
            LOGGER.warning(f"Sending '{data}' failed: {error!r}")
        self._pending_requests.append(payload)

    def add_subscriber(self, callback: Callable[[str], None] ):
        self._subscribers.append(callback)

    @property
    def mac(self) -> str:
        return self._mac

    @property
    def name(self) -> str:
        return self._name

    @property
    def model(self) -> str:
        return self._model

    @property
    def version(self) -> str:
        return self._version

    @property
    def serial(self) -> str:
        return self._serial

    @property
    def unique_id(self) -> str:
        """A stable id for the device: serial number, MAC address or host."""
        return self._serial or self._mac or self._host

    @property
    def transport(self) -> str:
        return self._transport

    @property
    def audio_outputs(self) -> List[str]:
        return self._aOutputs

    @property
    def video_outputs(self) -> List[str]:
        return self._vOutputs

    @property
    def video_inputs(self) -> List[str]:
        return self._inputs

    @property
    def clean_inputs(self) -> List[str]:
        return self._cleanInputs

    @property
    def is_online(self) -> bool:
        return self._wsState == WS_STATE_CONNECTED

    @property
    def matrix_audio(self) -> bool:
        return self._matrixAudio
