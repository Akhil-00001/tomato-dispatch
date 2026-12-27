import os
import secrets
import time
from typing import Annotated

import jwt
from fastapi import Depends, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from store import actor, transaction

SECRET = os.getenv("JWT_SECRET") or secrets.token_hex(32)
bearer = HTTPBearer(auto_error=False)


def require(condition, message, code=409):
    if not condition:
        raise HTTPException(code, message)


def token(uid, role):
    return jwt.encode(dict(sub=uid, role=role, exp=int(time.time())+86400),
                      SECRET, algorithm="HS256")


def authenticate(credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)]):
    require(credentials, "Bearer token required", 401)
    try:
        claims = jwt.decode(credentials.credentials, SECRET, algorithms=["HS256"],
                            options={"require": ["exp", "sub", "role"]})
    except jwt.InvalidTokenError:
        raise HTTPException(401, "Invalid or expired token")
    with transaction() as db:
        user = actor(db, claims["sub"])
        require(user and user["role"] == claims["role"], "Unknown account", 401)
    return claims


User = Annotated[dict, Depends(authenticate)]


def authorize(user, role, uid=None):
    require(user["role"] == "admin" or
            (user["role"] == role and (uid is None or uid == user["sub"])),
            "Access denied", 403)


if __name__ == "__main__":
    from uuid import uuid4
    from store import initialize

    if not os.getenv("JWT_SECRET"):
        raise SystemExit("Set JWT_SECRET first")
    initialize()
    uid = uuid4().hex
    with transaction(True) as db:
        db.execute("INSERT INTO actors(id,role) VALUES (?,'admin')", (uid,))
    print(token(uid, "admin"))
