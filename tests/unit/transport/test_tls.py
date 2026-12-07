import shutil
import ssl
from pathlib import Path

import pytest

from asyncnacos.transport.tls import TLS

_DATA = Path(__file__).parents[2] / "data"


@pytest.fixture
def pem(tmp_path: Path) -> Path:
    """A directory with a CA file, a client certificate and its key, all from the same self-signed certificate."""
    shutil.copy(_DATA / "tls_client.pem", tmp_path / "ca.pem")
    shutil.copy(_DATA / "tls_client.pem", tmp_path / "cert.pem")
    shutil.copy(_DATA / "tls_client.key", tmp_path / "key.pem")
    return tmp_path


@pytest.mark.parametrize(
    ("cert", "key"), [("client.pem", None), (None, "client.key")], ids=["cert-without-key", "key-without-cert"]
)
def test_construction_rejects_half_a_client_identity(cert: str | None, key: str | None) -> None:
    with pytest.raises(ValueError, match="cert and key together"):
        TLS(cert=cert, key=key)


def test_construction_reads_the_files_once_for_both_transports(pem: Path) -> None:
    tls = TLS(ca=pem / "ca.pem", cert=pem / "cert.pem", key=pem / "key.pem", server_name="nacos")
    for name in ("ca.pem", "cert.pem", "key.pem"):
        (pem / name).write_text("rotated")

    assert (tls.ca, tls.cert, tls.key, tls.server_name) == (
        (_DATA / "tls_client.pem").read_bytes(),
        (_DATA / "tls_client.pem").read_bytes(),
        (_DATA / "tls_client.key").read_bytes(),
        "nacos",
    )
    assert [cert["subject"] for cert in tls.ssl_context.get_ca_certs()] == [((("commonName", "asyncnacos-test"),),)]


def test_construction_reports_a_missing_file(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        TLS(ca=tmp_path / "missing.pem")


def test_construction_rejects_a_ca_file_that_is_not_pem(tmp_path: Path) -> None:
    (tmp_path / "ca.pem").write_text("not a certificate")

    with pytest.raises(ssl.SSLError):
        TLS(ca=tmp_path / "ca.pem")


def test_construction_rejects_a_key_that_is_not_pem(pem: Path) -> None:
    (pem / "key.pem").write_text("not a key")

    with pytest.raises(ssl.SSLError):
        TLS(cert=pem / "cert.pem", key=pem / "key.pem")


def test_repr_shows_no_key_material(pem: Path) -> None:
    secret = (pem / "key.pem").read_text().splitlines()[1]

    assert secret not in repr(TLS(cert=pem / "cert.pem", key=pem / "key.pem"))


def test_a_ca_file_with_non_ascii_text_outside_its_certificates_loads(tmp_path: Path) -> None:
    ca = tmp_path / "ca.pem"
    ca.write_bytes("# Zertifizierungsstelle für Prüfung\n".encode() + (_DATA / "tls_client.pem").read_bytes())

    tls = TLS(ca=ca)

    assert [cert["subject"] for cert in tls.ssl_context.get_ca_certs()] == [((("commonName", "asyncnacos-test"),),)]
