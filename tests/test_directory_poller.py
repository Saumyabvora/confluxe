import asyncio
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio

from src.adapters.legacy_3pl.poller import DirectoryPoller


@pytest.fixture
def dirs(tmp_path):
    watch = tmp_path / "incoming"
    processed = tmp_path / "processed"
    failed = tmp_path / "failed"
    return watch, processed, failed


@pytest.fixture
def mock_engine():
    engine = AsyncMock()
    engine.ingest = AsyncMock()
    return engine


@pytest.fixture
def mock_session_factory():
    session = AsyncMock()
    session.commit = AsyncMock()
    session.__aenter__ = AsyncMock(return_value=session)
    session.__aexit__ = AsyncMock(return_value=False)

    factory = MagicMock()
    factory.return_value = session
    return factory


@pytest.fixture
def poller(dirs, mock_engine, mock_session_factory):
    watch, processed, failed = dirs
    return DirectoryPoller(
        watch_dir=str(watch),
        processed_dir=str(processed),
        failed_dir=str(failed),
        engine=mock_engine,
        session_factory=mock_session_factory,
        poll_interval=1,
    )


class TestDirectoryPoller:
    @pytest.mark.asyncio
    async def test_start_creates_directories(self, poller, dirs):
        watch, processed, failed = dirs
        await poller.start()
        assert watch.exists()
        assert processed.exists()
        assert failed.exists()
        await poller.stop()

    @pytest.mark.asyncio
    async def test_poll_once_processes_xml(self, poller, dirs, mock_engine):
        watch, processed, failed = dirs
        watch.mkdir(parents=True, exist_ok=True)
        processed.mkdir(parents=True, exist_ok=True)
        failed.mkdir(parents=True, exist_ok=True)

        # Place an XML file
        xml_file = watch / "order1.xml"
        xml_file.write_text("<Order><OrderHeader/><LineItems/></Order>")

        await poller._poll_once()

        mock_engine.ingest.assert_called_once()
        call_kwargs = mock_engine.ingest.call_args
        assert call_kwargs.kwargs["source_channel"] == "legacy_3pl"

    @pytest.mark.asyncio
    async def test_successful_file_moves_to_processed(self, poller, dirs, mock_engine):
        watch, processed, failed = dirs
        watch.mkdir(parents=True, exist_ok=True)
        processed.mkdir(parents=True, exist_ok=True)
        failed.mkdir(parents=True, exist_ok=True)

        xml_file = watch / "good.xml"
        xml_file.write_text("<Order/>")

        await poller._poll_once()

        assert not xml_file.exists()
        assert (processed / "good.xml").exists()

    @pytest.mark.asyncio
    async def test_failed_file_moves_to_failed(self, poller, dirs, mock_engine):
        watch, processed, failed = dirs
        watch.mkdir(parents=True, exist_ok=True)
        processed.mkdir(parents=True, exist_ok=True)
        failed.mkdir(parents=True, exist_ok=True)

        mock_engine.ingest.side_effect = RuntimeError("processing error")

        xml_file = watch / "bad.xml"
        xml_file.write_text("<Order/>")

        await poller._poll_once()

        assert not xml_file.exists()
        assert (failed / "bad.xml").exists()

    @pytest.mark.asyncio
    async def test_not_implemented_moves_to_processed(self, poller, dirs, mock_engine):
        watch, processed, failed = dirs
        watch.mkdir(parents=True, exist_ok=True)
        processed.mkdir(parents=True, exist_ok=True)
        failed.mkdir(parents=True, exist_ok=True)

        mock_engine.ingest.side_effect = NotImplementedError("stubbed")

        xml_file = watch / "stub.xml"
        xml_file.write_text("<Order/>")

        await poller._poll_once()

        assert not xml_file.exists()
        assert (processed / "stub.xml").exists()

    @pytest.mark.asyncio
    async def test_stop_cancels_task(self, poller):
        await poller.start()
        assert poller._task is not None
        await poller.stop()
        assert poller._task is None

    @pytest.mark.asyncio
    async def test_ignores_non_xml_files(self, poller, dirs, mock_engine):
        watch, processed, failed = dirs
        watch.mkdir(parents=True, exist_ok=True)
        processed.mkdir(parents=True, exist_ok=True)
        failed.mkdir(parents=True, exist_ok=True)

        txt_file = watch / "readme.txt"
        txt_file.write_text("not an xml file")

        await poller._poll_once()

        mock_engine.ingest.assert_not_called()
        assert txt_file.exists()  # Still there, untouched
