import jwt
import datetime

# Path to your private RSA key in DER format
PRIVATE_KEY_PATH = "conf/private_key.der"

def load_private_key(path):
    with open(path, "rb") as key_file:
        return key_file.read()

def generate_jwt(private_key, issuer, key_id, subject="admin", email="admin@example.com", expire_hours=1):
    payload = {
        "sub": subject,
        "email": email,
        "iss": issuer,
        "iat": datetime.datetime.utcnow(),
        "exp": datetime.datetime.utcnow() + datetime.timedelta(hours=expire_hours),
    }

    headers = {
        "kid": key_id
    }

    token = jwt.encode(payload, private_key, algorithm="RS256", headers=headers)
    return token

if __name__ == "__main__":
    private_key = load_private_key(PRIVATE_KEY_PATH)
    issuer = "open-metadata.org"               # Must match your JWT_ISSUER in docker-compose
    key_id = "Gb389a-9f76-gdjs-a92j-0242bk94356"  # Must match JWT_KEY_ID in docker-compose

    token = generate_jwt(private_key, issuer, key_id)
    print("Generated JWT token:")
    print(token)

