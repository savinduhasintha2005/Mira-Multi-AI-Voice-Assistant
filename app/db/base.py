from sqlalchemy.orm import DeclarativeBase


class Base(DeclarativeBase):
    pass


import app.db.models  # noqa: E402,F401
