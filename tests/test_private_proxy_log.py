import logging
import stat

import pytest

from headroom.proxy import helpers
from headroom.proxy.private_log import PrivateRotatingFileHandler


def test_private_permissions_after_rotation(tmp_path):
    path = tmp_path / "proxy.log"
    path.write_text("older log data\n")
    path.chmod(0o644)
    handler = PrivateRotatingFileHandler(path, maxBytes=36, backupCount=2, encoding="utf-8")
    try:
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
        for _ in range(8):
            handler.emit(
                logging.LogRecord("test", logging.INFO, "", 0, "synthetic record", (), None)
            )
        assert {p.name for p in tmp_path.iterdir()} == {"proxy.log", "proxy.log.1", "proxy.log.2"}
        assert all(stat.S_IMODE(p.stat().st_mode) == 0o600 for p in tmp_path.iterdir())
    finally:
        handler.close()


def test_refuses_symlink_and_file_logging_remains_optional(tmp_path, monkeypatch, caplog):
    original = tmp_path / "elsewhere"
    original.write_text("preserve")
    path = tmp_path / "proxy.log"
    path.symlink_to(original)
    with pytest.raises(OSError):
        PrivateRotatingFileHandler(path, encoding="utf-8")
    monkeypatch.setattr(helpers, "_headroom_log_dir", lambda: tmp_path)
    monkeypatch.setattr(logging.getLogger("headroom"), "handlers", [caplog.handler])
    helpers._setup_file_logging()
    assert original.read_text() == "preserve"
    assert "File logging unavailable" in caplog.text
    assert str(original) not in caplog.text
