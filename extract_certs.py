from cryptography.hazmat.primitives.serialization import pkcs12
from cryptography.hazmat.primitives import serialization
import os

p12_file = r"C:\Users\PodryadovIM\Downloads\$244601.p12"
password = "@5pLCF95"

with open(p12_file, 'rb') as f:
    p12_data = f.read()

private_key, certificate, additional_certs = pkcs12.load_key_and_certificates(
    p12_data,
    password.encode() if password else None
)

os.makedirs("certs", exist_ok=True)

with open("certs/key.pem", "wb") as f:
    f.write(private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.TraditionalOpenSSL,
        encryption_algorithm=serialization.NoEncryption()
    ))

with open("certs/cert.pem", "wb") as f:
    f.write(certificate.public_bytes(serialization.Encoding.PEM))

print("✅ Готово!")
