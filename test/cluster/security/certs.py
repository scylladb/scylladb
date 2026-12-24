#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""
A certificate authority for tests that give a node, or a TLS peer, certificates of
their own: issue certificates, revoke them, write a CRL.

The files are what the openssl command line (3.x) writes for the same job, and what
the node's TLS library (GnuTLS, through Seastar) and Python's ssl both load: EC P-256
keys in the SEC1 PEM format of `openssl ecparam -genkey`, ECDSA SHA-256 signatures, a
subject with only a CN, the subject and authority key identifiers that openssl adds
by default, a CA certificate with a critical basicConstraints CA:TRUE, and leaf
certificates with basicConstraints CA:FALSE (openssl.cnf's usr_cert).

Two traps:
  - GnuTLS refuses a certificate whose notBefore, or a CRL whose lastUpdate, lies in
    the future. Every start time here is set CLOCK_SKEW in the past, so a file
    written a moment before the node reads it is already valid;
  - GnuTLS adds a CRL to the trust list only if it verifies against a trusted CA
    (gnutls_certificate_set_x509_crl_mem, used by Seastar's set_x509_crl), and drops
    one that does not without an error, so a broken CRL looks like a CRL that
    revokes nothing. The CA therefore has the cRLSign key usage (with keyCertSign:
    a CA certificate with a key usage needs both), and the CRL carries the CA's
    authority key identifier and a CRL number, as `openssl ca -gencrl` writes it.
"""
import datetime
import os
import pathlib
from dataclasses import dataclass

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

# How far in the past every certificate, revocation and CRL starts.
CLOCK_SKEW = datetime.timedelta(hours=1)
# How long certificates and CRLs stay valid: longer than any test.
VALIDITY = datetime.timedelta(days=1)


@dataclass(frozen=True)
class IssuedCertificate:
    """A certificate and its key, written as <name>.crt and <name>.key."""
    cert_path: pathlib.Path
    key_path: pathlib.Path
    common_name: str
    serial_number: int


def _now() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)


def _subject(common_name: str) -> x509.Name:
    return x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, common_name)])


def _write(directory: pathlib.Path, name: str, certificate: x509.Certificate,
           key: ec.EllipticCurvePrivateKey) -> tuple[pathlib.Path, pathlib.Path]:
    cert_path = directory / f"{name}.crt"
    key_path = directory / f"{name}.key"
    _replace(key_path, key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.TraditionalOpenSSL,
                                         serialization.NoEncryption()), mode=0o600)
    _replace(cert_path, certificate.public_bytes(serialization.Encoding.PEM))
    return cert_path, key_path


def _replace(path: pathlib.Path, content: bytes, mode: int = 0o644) -> None:
    """Write the file under a temporary name and rename it over path.

    A node that watches the file (certificates and CRLs are reloaded when they
    change) then never reads a half-written one. The key and the certificate of a
    pair are still two renames: a reload between them sees a pair that does not match.
    """
    tmp = path.with_name(path.name + ".tmp")
    with open(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode), "wb") as f:
        f.write(content)
    os.chmod(tmp, mode)
    os.replace(tmp, path)


class CertificateAuthority:
    """A CA with a self-signed certificate, written as <name>.crt and <name>.key into directory.

    issue() may be called any number of times, also for the same common name (a
    rotated certificate gets a new file name and a new serial number); write_crl()
    may be called again after more revocations, and writes a CRL with the next
    CRL number. Two instances are two unrelated CAs, even with the same common name.
    """

    def __init__(self, directory: str | os.PathLike, name: str, *, common_name: str | None = None):
        self.directory = pathlib.Path(directory)
        self.name = name
        self.common_name = common_name or name
        self._key = ec.generate_private_key(ec.SECP256R1())
        self._subject = _subject(self.common_name)
        self._serial_numbers: set[int] = set()
        self._revoked: dict[int, datetime.datetime] = {}
        self._crl_number = 0
        now = _now()
        self.not_valid_after = now + VALIDITY
        public_key = self._key.public_key()
        subject_key_id = x509.SubjectKeyIdentifier.from_public_key(public_key)
        self._authority_key_id = x509.AuthorityKeyIdentifier.from_issuer_subject_key_identifier(subject_key_id)
        certificate = (
            x509.CertificateBuilder()
            .subject_name(self._subject)
            .issuer_name(self._subject)
            .public_key(public_key)
            .serial_number(self._new_serial_number())
            .not_valid_before(now - CLOCK_SKEW)
            .not_valid_after(self.not_valid_after)
            .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
            .add_extension(x509.KeyUsage(digital_signature=False, content_commitment=False, key_encipherment=False,
                                         data_encipherment=False, key_agreement=False, key_cert_sign=True, crl_sign=True,
                                         encipher_only=False, decipher_only=False), critical=True)
            .add_extension(subject_key_id, critical=False)
            .add_extension(self._authority_key_id, critical=False)
            .sign(self._key, hashes.SHA256()))
        self.cert_path, self.key_path = _write(self.directory, name, certificate, self._key)

    def _new_serial_number(self) -> int:
        while (serial_number := x509.random_serial_number()) in self._serial_numbers:
            pass
        self._serial_numbers.add(serial_number)
        return serial_number

    def issue(self, name: str, *, common_name: str | None = None) -> IssuedCertificate:
        """A new key and a certificate for it signed by this CA, with subject CN common_name (default: name).

        Writes <name>.crt and <name>.key into the CA's directory, replacing files of that name.
        """
        common_name = common_name or name
        key = ec.generate_private_key(ec.SECP256R1())
        public_key = key.public_key()
        serial_number = self._new_serial_number()
        now = _now()
        certificate = (
            x509.CertificateBuilder()
            .subject_name(_subject(common_name))
            .issuer_name(self._subject)
            .public_key(public_key)
            .serial_number(serial_number)
            .not_valid_before(now - CLOCK_SKEW)
            .not_valid_after(min(now + VALIDITY, self.not_valid_after))
            .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=False)
            .add_extension(x509.SubjectKeyIdentifier.from_public_key(public_key), critical=False)
            .add_extension(self._authority_key_id, critical=False)
            .sign(self._key, hashes.SHA256()))
        cert_path, key_path = _write(self.directory, name, certificate, key)
        return IssuedCertificate(cert_path, key_path, common_name, serial_number)

    def revoke(self, certificate: IssuedCertificate) -> None:
        """Lists the certificate in the CRLs written from now on."""
        if certificate.serial_number not in self._serial_numbers:
            raise ValueError(f"{certificate.cert_path} was not issued by the CA {self.name}")
        self._revoked.setdefault(certificate.serial_number, _now() - CLOCK_SKEW)

    def write_crl(self, name: str = "crl") -> pathlib.Path:
        """Writes <name>.pem: a PEM CRL signed by this CA, listing every certificate revoked so far."""
        self._crl_number += 1
        now = _now()
        builder = (
            x509.CertificateRevocationListBuilder()
            .issuer_name(self._subject)
            .last_update(now - CLOCK_SKEW)
            .next_update(now + VALIDITY)
            .add_extension(x509.CRLNumber(self._crl_number), critical=False)
            .add_extension(self._authority_key_id, critical=False))
        for serial_number, revoked_at in self._revoked.items():
            builder = builder.add_revoked_certificate(
                x509.RevokedCertificateBuilder().serial_number(serial_number).revocation_date(revoked_at).build())
        path = self.directory / f"{name}.pem"
        _replace(path, builder.sign(self._key, hashes.SHA256()).public_bytes(serialization.Encoding.PEM))
        return path
