from pydantic import BaseModel
from typing import Optional


class Scrobble(BaseModel):
    listened_at: int
    track_name: str
    artist_name: str
    artist_mbid: Optional[str] = None
    album_name: str
    album_mbid: Optional[str] = None
    track_mbid: Optional[str] = None
    track_url: str
