"""Almacén del origen: objetos versionados + log de cambios (misma transacción)."""
import hashlib
import sqlite3
import threading


def make_etag(version: int, body: bytes) -> str:
    return '"%d-%s"' % (version, hashlib.sha256(body).hexdigest()[:16])


class Store:
    def __init__(self, path="/data/origin.db", log_retention=10000):
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.lock = threading.Lock()
        self.log_retention = log_retention
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS objects(
                key TEXT PRIMARY KEY, body BLOB, ctype TEXT,
                version INTEGER, deleted INTEGER DEFAULT 0,
                ttl INTEGER, max_stale INTEGER);
            CREATE TABLE IF NOT EXISTS changes(
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                key TEXT, version INTEGER, deleted INTEGER);
        """)

    # ---------- escritura ----------
    def _write(self, key, body, ctype, ttl, max_stale, deleted):
        """Debe llamarse con self.lock tomado. Devuelve (version, seq)."""
        with self.db:  # una transacción: objeto + log + truncado
            row = self.db.execute(
                "SELECT version FROM objects WHERE key=?", (key,)).fetchone()
            version = (row[0] if row else 0) + 1
            self.db.execute(
                "INSERT OR REPLACE INTO objects"
                "(key,body,ctype,version,deleted,ttl,max_stale) VALUES (?,?,?,?,?,?,?)",
                (key, body, ctype, version, int(deleted), ttl, max_stale))
            cur = self.db.execute(
                "INSERT INTO changes(key,version,deleted) VALUES (?,?,?)",
                (key, version, int(deleted)))
            seq = cur.lastrowid
            self.db.execute("DELETE FROM changes WHERE seq <= ?",
                            (seq - self.log_retention,))
        return version, seq

    def put(self, key, body: bytes, ctype, ttl, max_stale):
        with self.lock:
            return self._write(key, body, ctype, ttl, max_stale, deleted=False)

    def delete(self, key):
        """Tombstone versionado. None si no existe o ya estaba eliminado."""
        with self.lock:
            cur = self.get(key, _locked=True)
            if cur is None or cur["deleted"]:
                return None
            return self._write(key, b"", cur["ctype"], cur["ttl"],
                               cur["max_stale"], deleted=True)

    # ---------- lectura ----------
    def get(self, key, _locked=False):
        row = self.db.execute(
            "SELECT key,body,ctype,version,deleted,ttl,max_stale "
            "FROM objects WHERE key=?", (key,)).fetchone()
        if row is None:
            return None
        return dict(zip(("key", "body", "ctype", "version", "deleted",
                         "ttl", "max_stale"), row))

    def last_seq(self):
        row = self.db.execute(
            "SELECT seq FROM sqlite_sequence WHERE name='changes'").fetchone()
        return row[0] if row else 0

    def changes(self, since: int, limit: int = 1000):
        with self.lock:
            last = self.last_seq()
            row = self.db.execute("SELECT MIN(seq) FROM changes").fetchone()
            min_seq = row[0] if row[0] is not None else last + 1
            if since + 1 < min_seq:  # log truncado: el borde debe resincronizar
                return {"entries": [], "last_seq": last,
                        "min_seq": min_seq, "full_resync": True}
            rows = self.db.execute(
                "SELECT seq,key,version,deleted FROM changes "
                "WHERE seq > ? ORDER BY seq LIMIT ?", (since, limit)).fetchall()
            entries = [{"seq": s, "key": k, "version": v, "deleted": bool(d)}
                       for s, k, v, d in rows]
            return {"entries": entries, "last_seq": last,
                    "min_seq": min_seq, "full_resync": False}
