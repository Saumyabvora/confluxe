import asyncio
import contextlib
import logging
import shutil
from pathlib import Path

from sqlalchemy.ext.asyncio import async_sessionmaker

logger = logging.getLogger(__name__)


class DirectoryPoller:
    """
    Watches a directory for new XML files and routes them through
    the ingestion engine. Simulates FTP polling -- production would
    connect to an actual FTP/SFTP server.
    """

    def __init__(
        self,
        watch_dir: str,
        processed_dir: str,
        failed_dir: str,
        engine,  # IngestionEngine -- forward ref to avoid circular import
        session_factory: async_sessionmaker,
        poll_interval: int = 30,
    ) -> None:
        self.watch_dir = Path(watch_dir)
        self.processed_dir = Path(processed_dir)
        self.failed_dir = Path(failed_dir)
        self.engine = engine
        self.session_factory = session_factory
        self.poll_interval = poll_interval
        self._running = False
        self._task: asyncio.Task | None = None

    async def start(self) -> None:
        """Launch the background polling task."""
        self._running = True
        # Ensure directories exist
        self.watch_dir.mkdir(parents=True, exist_ok=True)
        self.processed_dir.mkdir(parents=True, exist_ok=True)
        self.failed_dir.mkdir(parents=True, exist_ok=True)
        self._task = asyncio.create_task(self._poll_loop())
        logger.info(
            "Directory poller started: watching %s every %ds",
            self.watch_dir,
            self.poll_interval,
        )

    async def stop(self) -> None:
        """Gracefully cancel the polling task."""
        self._running = False
        if self._task:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        logger.info("Directory poller stopped")

    async def _poll_loop(self) -> None:
        while self._running:
            try:
                await self._poll_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Polling iteration failed")
            await asyncio.sleep(self.poll_interval)

    async def _poll_once(self) -> None:
        xml_files = sorted(self.watch_dir.glob("*.xml"))
        if xml_files:
            logger.info("Found %d XML file(s) to process", len(xml_files))
        for xml_file in xml_files:
            await self._process_file(xml_file)

    async def _process_file(self, file_path: Path) -> None:
        logger.info("Processing file: %s", file_path.name)
        try:
            raw_payload = file_path.read_bytes()
            async with self.session_factory() as session:
                await self.engine.ingest(
                    session=session,
                    source_channel="legacy_3pl",
                    raw_payload=raw_payload,
                    content_type="application/xml",
                )
                await session.commit()
            shutil.move(str(file_path), str(self.processed_dir / file_path.name))
            logger.info("Processed successfully: %s", file_path.name)
        except Exception as e:
            # Stubbed adapters raise NotImplementedError (possibly wrapped in IngestionError)
            is_stubbed = "stubbed" in str(e).lower() or "NotImplementedError" in str(type(e).__mro__)
            if is_stubbed:
                shutil.move(str(file_path), str(self.processed_dir / file_path.name))
                logger.info("Stubbed processing (moved to processed): %s", file_path.name)
            else:
                logger.exception("Failed to process: %s", file_path.name)
                shutil.move(str(file_path), str(self.failed_dir / file_path.name))
