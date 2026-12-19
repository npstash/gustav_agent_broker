"""certtool: the names, the validity, the key file and the auth command."""
import datetime
import ipaddress
import shlex
from pathlib import Path

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

from gustav_agent_broker_service import certtool
from gustav_agent_broker_service import config as cfg

NAMES = ["broker", "localhost", "127.0.0.1", "192.0.2.10", "broker.example.net"]
CONFIG_TEXT = """\
cert:
  file: tls/server.crt
  names: [{names}]
  validity_years: {years}
credentials:
  vault: vault-example
  secrets:
    tls_private_key: {{system: "Example TLS 01"}}
"""


def auth_command(out: str) -> list[str]:
    """The printed auth command as its arguments."""
    [line] = [line for line in out.splitlines() if line.strip().startswith("auth ")]
    return shlex.split(line)


def san(cert: x509.Certificate) -> tuple[set[str], set[str]]:
    ext = cert.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
    return set(ext.get_values_for_type(x509.DNSName)), {str(a) for a in ext.get_values_for_type(x509.IPAddress)}


def make_config(tmp_path: Path, names: list[str] = NAMES, years: int = 10) -> Path:
    path = tmp_path / "config.yaml"
    path.write_text(CONFIG_TEXT.format(names=", ".join(names), years=years), encoding="utf-8")
    return path


def test_names_are_told_apart() -> None:
    cert_pem, _ = certtool.make_key_pair(NAMES, days=2)
    dns, ips = san(x509.load_pem_x509_certificate(cert_pem))
    assert dns == {"broker", "localhost", "broker.example.net"}
    assert ips == {"127.0.0.1", "192.0.2.10"}


def test_ipv6_name_is_an_address() -> None:
    cert_pem, _ = certtool.make_key_pair(["::1", "host"], days=2)
    dns, ips = san(x509.load_pem_x509_certificate(cert_pem))
    assert dns == {"host"} and ips == {str(ipaddress.ip_address("::1"))}


def test_certificate_kind_and_extensions() -> None:
    cert_pem, key_pem = certtool.make_key_pair(NAMES, days=3650)
    cert = x509.load_pem_x509_certificate(cert_pem)
    assert cert.subject == cert.issuer
    assert cert.subject.get_attributes_for_oid(NameOID.COMMON_NAME)[0].value == "agent-broker"
    public = cert.public_key()
    assert isinstance(public, ec.EllipticCurvePublicKey) and public.curve.name == "secp256r1"
    key = serialization.load_pem_private_key(key_pem.encode("ascii"), password=None)
    assert key.public_key().public_numbers() == public.public_numbers()   # type: ignore[union-attr]
    basic = cert.extensions.get_extension_for_class(x509.BasicConstraints)
    assert basic.critical and basic.value.ca and basic.value.path_length == 0
    usage = cert.extensions.get_extension_for_class(x509.KeyUsage)
    assert usage.critical and usage.value.digital_signature and usage.value.key_cert_sign
    eku = cert.extensions.get_extension_for_class(x509.ExtendedKeyUsage).value
    assert list(eku) == [ExtendedKeyUsageOID.SERVER_AUTH]
    days = (cert.not_valid_after_utc - datetime.datetime.now(datetime.timezone.utc)).days
    assert 3649 <= days <= 3650


def test_default_configuration_follows_the_design() -> None:
    conf = cfg.ConfigFile(certtool.CONFIG_FILE, certtool.VALIDATORS)
    assert conf.get_list("cert.names") == ["localhost", "127.0.0.1"]
    assert conf.get_int("cert.validity_years") == 10
    assert conf.get_str("credentials.vault") == "vault-gustav_agent_broker"
    assert conf.get_str_map("credentials.secrets.tls_private_key") == {"key": "private_key"}   # no system
    assert cfg.resolve_path(certtool.PROJECT, conf.get_str("cert.file")) == certtool.PROJECT / "tls" / "server.crt"


def test_main_uses_the_configured_names_and_validity(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    names = ["a.example", "10.0.0.7"]
    cert_file = tmp_path / "out" / "server.crt"
    args = ["--config", str(make_config(tmp_path, names, years=2)), "--cert", str(cert_file)]
    assert certtool.main(args) == 0
    cert = x509.load_pem_x509_certificate(cert_file.read_bytes())
    assert san(cert) == ({"a.example"}, {"10.0.0.7"})
    days = (cert.not_valid_after_utc - datetime.datetime.now(datetime.timezone.utc)).days
    assert 729 <= days <= 730
    key_file = cert_file.parent / "key.pem"
    assert key_file.stat().st_mode & 0o777 == 0o600
    key_pem = key_file.read_text(encoding="ascii")
    assert key_pem.startswith("-----BEGIN PRIVATE KEY-----")
    key = serialization.load_pem_private_key(key_pem.encode("ascii"), password=None)
    assert key.public_key().public_numbers() == cert.public_key().public_numbers()   # type: ignore[union-attr]
    # The output gives the auth command and the deletion of the key file, and no part of the key.
    captured = capsys.readouterr()
    assert auth_command(captured.out) == ["auth", "--vault", "vault-example", "set-system", "Example TLS 01",
                                          "--secret-file", f"private_key={key_file}"]
    assert f"delete {key_file}" in captured.out
    assert "PRIVATE" not in captured.out + captured.err
    assert key_pem.splitlines()[1] not in captured.out + captured.err
    assert b"PRIVATE" not in cert_file.read_bytes()


def test_existing_key_file_stops_before_any_write(tmp_path: Path) -> None:
    (tmp_path / "key.pem").write_text("old", encoding="ascii")
    with pytest.raises(SystemExit):
        certtool.main(["--config", str(make_config(tmp_path)), "--cert", str(tmp_path / "c.crt")])
    assert (tmp_path / "key.pem").read_text(encoding="ascii") == "old" and not (tmp_path / "c.crt").exists()


def test_options_replace_the_configured_system_and_vault(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    args = ["--config", str(make_config(tmp_path)), "--cert", str(tmp_path / "c.crt"),
            "--system", "Other system", "--vault", "vault-other", "--days", "5"]
    assert certtool.main(args) == 0
    command = auth_command(capsys.readouterr().out)
    assert command[:5] == ["auth", "--vault", "vault-other", "set-system", "Other system"]
    cert = x509.load_pem_x509_certificate((tmp_path / "c.crt").read_bytes())
    assert (cert.not_valid_after_utc - datetime.datetime.now(datetime.timezone.utc)).days in (4, 5)


@pytest.mark.parametrize("names", [[], ["", "x"]])
def test_bad_names_stop_before_any_write(tmp_path: Path, names: list[str]) -> None:
    path = tmp_path / "config.yaml"
    path.write_text(CONFIG_TEXT.format(names=", ".join(f'"{n}"' for n in names), years=10), encoding="utf-8")
    with pytest.raises(SystemExit):
        certtool.main(["--config", str(path), "--cert", str(tmp_path / "c.crt")])
    assert not (tmp_path / "c.crt").exists() and not (tmp_path / "key.pem").exists()


def test_host_configuration_replaces_the_names_and_places_the_certificate(
        tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    host = tmp_path / "host"
    host.mkdir()
    local = host / "certtool.yaml"
    local.write_text("cert:\n  file: server.crt\n  names: [broker.example.net, 192.0.2.10]\n"
                     "credentials:\n  secrets:\n    tls_private_key: {system: \"Example TLS 02\"}\n", encoding="utf-8")
    assert certtool.main(["--config", str(local)]) == 0
    cert = x509.load_pem_x509_certificate((host / "server.crt").read_bytes())
    assert san(cert) == ({"broker.example.net"}, {"192.0.2.10"})
    assert (host / "key.pem").is_file()
    # The system of the host, the vault and the key of the project.
    assert auth_command(capsys.readouterr().out) == [
        "auth", "--vault", "vault-gustav_agent_broker", "set-system", "Example TLS 02",
        "--secret-file", f"private_key={host / 'key.pem'}"]


def test_missing_host_configuration_stops_before_any_write(tmp_path: Path) -> None:
    with pytest.raises(SystemExit):
        certtool.main(["--config", str(tmp_path / "none.yaml"), "--cert", str(tmp_path / "c.crt")])
    assert not (tmp_path / "c.crt").exists() and not (tmp_path / "key.pem").exists()


def test_missing_system_stops_before_any_write(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    local = tmp_path / "certtool.yaml"
    local.write_text("cert:\n  names: [broker.example.net]\n", encoding="utf-8")
    with pytest.raises(SystemExit):
        certtool.main(["--config", str(local), "--cert", str(tmp_path / "c.crt")])
    assert not (tmp_path / "c.crt").exists() and not (tmp_path / "key.pem").exists()
    capsys.readouterr()
    # --system gives the system without a configuration of the host.
    assert certtool.main(["--config", str(local), "--cert", str(tmp_path / "c.crt"), "--system", "Example TLS 03"]) == 0
    assert auth_command(capsys.readouterr().out)[4] == "Example TLS 03"
