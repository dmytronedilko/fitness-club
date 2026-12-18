"""A Docker secret arrives as a file named by NAME_FILE (Д6.4)."""

from fitclub.platform import config


def test_a_secret_is_read_from_the_file_and_trimmed(tmp_path, monkeypatch):
    path = tmp_path / "token"
    path.write_text("from-file\n", encoding="utf-8")
    monkeypatch.setenv("API_TOKEN_FILE", str(path))
    monkeypatch.setenv("API_TOKEN", "from-env")
    assert config._secret("API_TOKEN", "d") == "from-file"


def test_without_a_file_the_variable_and_then_the_default_are_used(monkeypatch):
    monkeypatch.delenv("X_SECRET_FILE", raising=False)
    monkeypatch.delenv("X_SECRET", raising=False)
    assert config._secret("X_SECRET", "d") == "d"
    monkeypatch.setenv("X_SECRET", "e")
    assert config._secret("X_SECRET", "d") == "e"
