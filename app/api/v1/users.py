from fastapi import APIRouter, Depends, Response, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.deps import get_current_user
from app.db.models import AuditLog, User
from app.db.session import get_db
from app.schemas.auth import UserOut

router = APIRouter()


@router.get("/me", response_model=UserOut)
async def read_me(user: User = Depends(get_current_user)):
    return user


@router.delete("/me", status_code=status.HTTP_204_NO_CONTENT)
async def delete_me(user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    # Log first: audit_log has no FK, so the record survives the deletion.
    db.add(AuditLog(user_id=user.id, action="account.deleted", subject=str(user.id)))
    await db.delete(user)  # ON DELETE CASCADE removes conversations, consents, profiles, etc.
    await db.commit()
    return Response(status_code=status.HTTP_204_NO_CONTENT)