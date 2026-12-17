import pytest

from fitclub.platform import config, faults


class Died(Exception):
    pass


@pytest.fixture
def armed(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "FAULTS", True)
    monkeypatch.setattr(config, "FAULT_DIR", str(tmp_path))

    def die(code):
        raise Died(code)

    monkeypatch.setattr(faults.os, "_exit", die)
    (tmp_path / "somewhere").touch()
    return tmp_path


def test_fires_once_and_removes_the_mark(armed, capsys):
    with pytest.raises(Died):
        faults.fault("somewhere")
    assert not (armed / "somewhere").exists()
    assert "fault.hit" in capsys.readouterr().out
    faults.fault("somewhere")  # the mark is gone: no second failure


def test_other_places_are_not_affected(armed):
    faults.fault("elsewhere")
    assert (armed / "somewhere").exists()


def test_disabled_without_faults_on(armed, monkeypatch):
    monkeypatch.setattr(config, "FAULTS", False)
    faults.fault("somewhere")
    assert (armed / "somewhere").exists()
