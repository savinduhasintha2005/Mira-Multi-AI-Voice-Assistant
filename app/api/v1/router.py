from fastapi import APIRouter

from app.api.v1 import auth, conversations, users

api_router = APIRouter()
api_router.include_router(auth.router, prefix="/auth", tags=["auth"])
api_router.include_router(users.router, tags=["users"])
api_router.include_router(conversations.router, prefix="/conversations", tags=["conversations"])