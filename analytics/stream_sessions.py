"""A session state machine. PostgreSQL persists session state across Spark restarts."""
import os
from contextlib import closing
from datetime import timedelta, timezone

from common import connect

GAP=timedelta(minutes=10)
DELAY=os.getenv("WATERMARK_DELAY","3 minutes")


def publish(cursor, club, member, start, end, reason):
    cursor.execute("""INSERT INTO stream_sessions VALUES(%s,%s,%s,%s,%s)
        ON CONFLICT(club_id,member_id,started_at) DO NOTHING""",(club,member,start,end,reason))
    cursor.execute("DELETE FROM session_active WHERE club_id=%s AND member_id=%s",
                   (club,member))


def sessions_sink(batch, batch_id):
    with closing(connect()) as connection, connection, connection.cursor() as cursor:
        cursor.execute("""INSERT INTO session_committed_batches VALUES(%s)
            ON CONFLICT DO NOTHING RETURNING batch_id""",(batch_id,))
        if cursor.fetchone() is None:
            # A stateful upstream requires full consumption even on a replay.
            for _ in batch.toLocalIterator():
                pass
            return
        cursor.execute("SELECT max_event_at,max_event_at-%s::interval FROM session_watermark WHERE name='entries'",(DELAY,))
        old=cursor.fetchone()
        highest, previous=(old if old else (None,None))
        for row in batch.toLocalIterator():
            moment=row.event_time.replace(tzinfo=timezone.utc)
            if highest is None or moment>highest:
                highest=moment
            if row.direction=="watermark" or (previous and moment<=previous):
                continue
            cursor.execute("""INSERT INTO session_pending VALUES(%s,%s,%s,%s,%s)
                ON CONFLICT(event_id) DO NOTHING""",(row.event_id,row.club_id,row.member_id,row.direction,moment))
        if highest is None:
            return
        cursor.execute("""INSERT INTO session_watermark VALUES('entries',%s) ON CONFLICT(name)
            DO UPDATE SET max_event_at=greatest(session_watermark.max_event_at,excluded.max_event_at)
            RETURNING max_event_at-%s::interval""",(highest,DELAY))
        boundary=cursor.fetchone()[0]
        cursor.execute("""SELECT event_id,club_id,member_id,direction,event_time FROM session_pending
            WHERE event_time<=%s ORDER BY event_time,event_id""",(boundary,))
        for event_id,club,member,direction,moment in cursor.fetchall():
            cursor.execute("SELECT started_at,last_at FROM session_active WHERE club_id=%s AND member_id=%s",
                           (club,member))
            session=cursor.fetchone()
            if session and session[1]+GAP<=moment:
                publish(cursor,club,member,session[0],session[1]+GAP,"timeout")
                session=None
            if direction=="out" and session:
                publish(cursor,club,member,session[0],moment,"out")
            elif direction=="in":
                cursor.execute("""INSERT INTO session_active VALUES(%s,%s,%s,%s)
                    ON CONFLICT(club_id,member_id) DO UPDATE SET last_at=excluded.last_at""",
                    (club,member,moment,moment))
            cursor.execute("DELETE FROM session_pending WHERE event_id=%s",(event_id,))
        cursor.execute("""SELECT club_id,member_id,started_at,last_at FROM session_active
            WHERE last_at+interval '10 minutes'<=%s""",(boundary,))
        for club,member,start,last in cursor.fetchall():
            publish(cursor,club,member,start,last+GAP,"timeout")
    print(f"session.batch_committed id={batch_id}",flush=True)
