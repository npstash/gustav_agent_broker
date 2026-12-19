"""Make a new key pair for the broker.

config/certtool.yaml holds the default values. The file of --config replaces the values of the same
keys. Keep the file of a host, with its names, in the deployment project of the host.
Write the certificate to cert.file. A relative path starts at the folder of its configuration file.
Write the private key to key.pem beside the certificate, with the mode 600. Never show the key.
Then print the auth command that puts the key into the vault. Delete key.pem after that command.
The names in the certificate are cert.names of the configuration. A name that is an IP address
becomes an IP address entry. Each other name becomes a DNS name.

Usage: run.sh cert [--config FILE] [--vault NAME] [--system NAME] [--cert FILE] [--days N]
"""
from __future__ import annotations

import argparse
import datetime
import ipaddress
import os
import shlex
import sys
from collections.abc import Sequence
from pathlib import Path

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

from gustav_agent_broker_client.jsontypes import JsonValue

from . import config as cfg

PROJECT = Path(__file__).resolve().parents[2]
CONFIG_FILE = PROJECT / "config" / "certtool.yaml"
COMMON_NAME = "agent-broker"
# The file of the private key, in the folder of the certificate.
KEY_FILE_NAME = "key.pem"
DAYS_PER_YEAR = 365


def names_validator(value: JsonValue) -> None:
    """A non-empty list of non-empty strings."""
    if not isinstance(value, list) or not value or not all(isinstance(v, str) and v.strip() for v in value):
        raise cfg.ConfigError("the value must be a non-empty list of names")


VALIDATORS = {
    "cert.file": lambda v: None,
    "cert.names": names_validator,
    "cert.validity_years": cfg.number_range(low=1),
    "credentials.vault": lambda v: None,
    "credentials.secrets.tls_private_key": cfg.secret_ref,
}


def alt_names(names: Sequence[str]) -> list[x509.GeneralName]:
    """The subject alternative names: an IP address entry for an IP address, else a DNS name."""
    result: list[x509.GeneralName] = []
    for name in names:
        name = name.strip()
        try:
            result.append(x509.IPAddress(ipaddress.ip_address(name)))
        except ValueError:
            result.append(x509.DNSName(name))
    return result


def make_key_pair(names: Sequence[str], days: int) -> tuple[bytes, str]:
    """Return (certificate PEM, private key PEM). The key is ECDSA P-256."""
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, COMMON_NAME)])
    now = datetime.datetime.now(datetime.timezone.utc)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=5))
        .not_valid_after(now + datetime.timedelta(days=days))
        .add_extension(x509.SubjectAlternativeName(alt_names(names)), critical=False)
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .add_extension(x509.KeyUsage(
            digital_signature=True, key_encipherment=False, content_commitment=False,
            data_encipherment=False, key_agreement=False, key_cert_sign=True, crl_sign=False,
            encipher_only=False, decipher_only=False), critical=True)
        .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
        .sign(key, hashes.SHA256())
    )
    cert_pem = cert.public_bytes(serialization.Encoding.PEM)
    key_pem = key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption()).decode("ascii")
    return cert_pem, key_pem


def write_key(key_pem: str, key_file: Path) -> None:
    """Write the key to a new file with the mode 600. Stop if the file exists."""
    fd = os.open(key_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="ascii") as handle:
        handle.write(key_pem)


def cert_base(conf: cfg.ConfigFile) -> Path:
    """The folder of the configuration file that sets cert.file: the start of a relative path."""
    if conf.local_path is not None and conf.local is not None \
            and any(key == "cert.file" for key, _ in cfg.leaves(conf.local)):
        return conf.local_path.resolve().parent
    return PROJECT


def configured_system(conf: cfg.ConfigFile) -> str:
    """The system of the private key in the vault. The project names no system: the file of --config gives it."""
    system = conf.get("credentials.secrets.tls_private_key.system", "")
    if not isinstance(system, str) or not system:
        raise cfg.ConfigError("give the system of the private key: credentials.secrets.tls_private_key.system "
                              "in the file of --config, or --system")
    return system


def main(argv: Sequence[str] | None = None) -> int:
    """Run certtool."""
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--vault", help="default: credentials.vault of the configuration")
    parser.add_argument("--system", help="default: credentials.secrets.tls_private_key.system of the file of --config")
    parser.add_argument("--cert", type=Path, help="default: cert.file of the configuration")
    parser.add_argument("--days", type=int, help="default: cert.validity_years of the configuration")
    parser.add_argument("--config", type=Path, help="the configuration of the host; it replaces default values")
    args = parser.parse_args(argv)
    try:
        if args.config is not None and not args.config.is_file():
            raise cfg.ConfigError(f"configuration file not found: {args.config}")
        conf = cfg.ConfigFile(CONFIG_FILE, VALIDATORS, local_path=args.config)
        key_name = conf.get_str("credentials.secrets.tls_private_key.key")
        system: str = args.system or configured_system(conf)
        vault_name: str = args.vault or conf.get_str("credentials.vault")
        cert: Path = args.cert or cfg.resolve_path(cert_base(conf), conf.get_str("cert.file"))
        names = cfg.as_str_list("cert.names", conf.get("cert.names"))
        days: int = args.days or round(conf.get_float("cert.validity_years") * DAYS_PER_YEAR)
        key_file = cert.parent / KEY_FILE_NAME
        if key_file.exists():
            raise cfg.ConfigError(f"the key file {key_file} exists; delete it first")
    except cfg.ConfigError as exc:
        parser.error(str(exc))
    cert_pem, key_pem = make_key_pair(names, days)
    cert.parent.mkdir(parents=True, exist_ok=True)
    write_key(key_pem, key_file)
    cert.write_bytes(cert_pem)
    print(f"Certificate written to {cert}")
    print(f"Private key written to {key_file}")
    print("Put the key into the vault:")
    command = ["auth", "--vault", vault_name, "set-system", system, "--secret-file", f"{key_name}={key_file}"]
    print(f"  {shlex.join(command)}")
    print(f"Then delete {key_file}. Commit the vault change. Deploy the certificate. Then restart the broker.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
