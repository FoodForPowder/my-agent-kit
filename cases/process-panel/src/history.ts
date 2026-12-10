import { DatabaseSync } from 'node:sqlite';
import type { Container, History } from './api.ts';
import type { DockerEvent, ObservedContainer } from './docker.ts';

const nanosPerMs = 1_000_000n;
const retentionMs = 7 * 86_400_000;

function isoDate(nanos: string): string {
  return new Date(Number(BigInt(nanos) / nanosPerMs)).toISOString();
}

export function openHistory(path: string, now: () => number) {
  const db = new DatabaseSync(path);
  db.exec(`
    CREATE TABLE IF NOT EXISTS runs (
      id INTEGER PRIMARY KEY,
      container_id TEXT NOT NULL,
      name TEXT NOT NULL,
      project TEXT,
      started_ns INTEGER,
      finished_ns INTEGER,
      exit_code INTEGER,
      oom_killed INTEGER NOT NULL DEFAULT 0,
      start_inferred INTEGER NOT NULL DEFAULT 0,
      finish_inferred INTEGER NOT NULL DEFAULT 0
    );
    CREATE INDEX IF NOT EXISTS runs_container_open ON runs(container_id) WHERE finished_ns IS NULL;
    CREATE INDEX IF NOT EXISTS runs_finished ON runs(finished_ns);
    CREATE TABLE IF NOT EXISTS lifecycle_events (
      time_ns INTEGER NOT NULL,
      container_id TEXT NOT NULL,
      action TEXT NOT NULL,
      PRIMARY KEY (time_ns, container_id, action)
    ) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS latest_snapshot (
      singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
      updated_at TEXT NOT NULL,
      containers TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS history_gaps (
      start_ns INTEGER NOT NULL,
      end_ns INTEGER NOT NULL,
      PRIMARY KEY (start_ns, end_ns)
    ) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS event_cursor (
      singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
      time_ns INTEGER NOT NULL,
      event_key TEXT NOT NULL
    );
  `);

  const saveEvent = db.prepare('INSERT OR IGNORE INTO lifecycle_events VALUES (?, ?, ?)');
  const saveCursor = db.prepare(`
    INSERT INTO event_cursor VALUES (1, ?, ?)
    ON CONFLICT(singleton) DO UPDATE SET time_ns = excluded.time_ns, event_key = excluded.event_key
    WHERE excluded.time_ns >= event_cursor.time_ns
  `);
  const startRun = db.prepare(`
    INSERT INTO runs (container_id, name, project, started_ns, oom_killed, start_inferred) VALUES (?, ?, ?, ?, ?, ?)
  `);
  const getOpen = db.prepare(`
    SELECT id, start_inferred FROM runs WHERE container_id = ? AND finished_ns IS NULL
      AND (started_ns <= ? OR started_ns IS NULL)
    ORDER BY started_ns DESC LIMIT 1
  `);
  const latestRunAt = db.prepare(`
    SELECT id, finished_ns IS NOT NULL AS finished, finish_inferred FROM runs
    WHERE container_id = ? AND (started_ns <= ? OR started_ns IS NULL)
    ORDER BY started_ns DESC, id DESC LIMIT 1
  `);
  const setInspectedStart = db.prepare('UPDATE runs SET started_ns = ?, start_inferred = 1 WHERE id = ?');
  const confirmStart = db.prepare('UPDATE runs SET started_ns = ?, start_inferred = 0 WHERE id = ?');
  const finishRun = db.prepare('UPDATE runs SET finished_ns = ?, exit_code = ?, finish_inferred = ? WHERE id = ?');
  const openRuns = db.prepare('SELECT id, container_id, CAST(started_ns AS TEXT) AS started FROM runs WHERE finished_ns IS NULL');
  const hasCompletedRun = db.prepare('SELECT 1 FROM runs WHERE container_id = ? AND finished_ns >= ? LIMIT 1');
  const finishWithoutStart = db.prepare(`
    INSERT INTO runs (container_id, name, project, finished_ns, exit_code) VALUES (?, ?, ?, ?, ?)
  `);
  const markOom = db.prepare('UPDATE runs SET oom_killed = 1 WHERE id = ?');
  const completedRuns = db.prepare(`
    SELECT container_id, name, project, CAST(started_ns AS TEXT) AS started,
      CAST(finished_ns AS TEXT) AS finished, exit_code, oom_killed, finish_inferred
    FROM runs WHERE finished_ns IS NOT NULL ORDER BY finished_ns DESC, id DESC
  `);

  const recordGap = db.prepare('INSERT OR IGNORE INTO history_gaps VALUES (?, ?)');
  const completedGaps = db.prepare(`
    SELECT CAST(start_ns AS TEXT) AS started, CAST(end_ns AS TEXT) AS finished
    FROM history_gaps ORDER BY end_ns DESC
  `);
  const getCursor = db.prepare('SELECT CAST(time_ns AS TEXT) AS time, event_key FROM event_cursor');
  const latestSnapshot = db.prepare('SELECT updated_at, containers FROM latest_snapshot');
  const saveSnapshot = db.prepare('INSERT OR REPLACE INTO latest_snapshot VALUES (1, ?, ?)');
  const deleteRuns = db.prepare('DELETE FROM runs WHERE finished_ns <= ?');
  const deleteEvents = db.prepare('DELETE FROM lifecycle_events WHERE time_ns <= ?');
  const deleteGaps = db.prepare('DELETE FROM history_gaps WHERE end_ns <= ?');

  function transaction(action: () => void) {
    db.exec('BEGIN');
    try {
      action();
      db.exec('COMMIT');
    } catch (error) {
      db.exec('ROLLBACK');
      throw error;
    }
  }

  function prune() {
    const cutoff = BigInt(now() - retentionMs) * nanosPerMs;
    deleteRuns.run(cutoff);
    deleteEvents.run(cutoff);
    deleteGaps.run(cutoff);
  }

  prune();
  return {
    prune,
    cursor() {
      const row = getCursor.get();
      return row ? { time: BigInt(row.time as string), key: row.event_key as string } : null;
    },

    latestSnapshot() {
      const row = latestSnapshot.get();
      return row ? {
        updatedAt: row.updated_at as string,
        containers: JSON.parse(row.containers as string) as Container[],
      } : null;
    },

    saveSnapshot(containers: Container[], updatedAt: string) {
      saveSnapshot.run(updatedAt, JSON.stringify(containers));
    },

    recordGap(startedAt: bigint, finishedAt: bigint) {
      if (startedAt < finishedAt) recordGap.run(startedAt, finishedAt);
    },

    reconcile(observations: ObservedContainer[], listStartedAt: bigint, observedAt: bigint) {
      const current = new Map(observations.map(item => [item.container.id, item]));
      transaction(() => {
        for (const run of openRuns.all()) {
          const id = run.container_id as string;
          const startedAt = run.started === null ? null : BigInt(run.started as string);
          const observed = current.get(id);
          if (!observed && (startedAt === null || startedAt <= listStartedAt)) {
            finishRun.run(observedAt, null, 1, run.id);
          } else if (observed?.startedAt != null && startedAt != null && observed.startedAt > startedAt) {
            finishRun.run(observed.startedAt, null, 1, run.id);
          } else {
            if (observed?.startedAt != null && startedAt === null) setInspectedStart.run(observed.startedAt, run.id);
            current.delete(id);
          }
        }
        for (const { container, startedAt } of current.values()) {
          if (container.state !== 'restarting' && startedAt !== null && !hasCompletedRun.get(container.id, startedAt)) {
            startRun.run(container.id, container.name, container.project, startedAt, 0, 1);
          }
        }
      });
    },

    record(event: DockerEvent, canConfirmInferredStart = true) {
      const { timeNano, type, action, actorId, attributes } = event;
      transaction(() => {
        if (type === 'container' && ['start', 'die', 'oom'].includes(action)
          && saveEvent.run(timeNano, actorId, action).changes) {
          const open = getOpen.get(actorId, timeNano);
          const name = attributes.name || actorId;
          const project = attributes['com.docker.compose.project'] || null;
          if (action === 'start') {
            if (canConfirmInferredStart && open?.start_inferred === 1) {
              confirmStart.run(timeNano, open.id);
            } else {
              if (open) finishRun.run(timeNano, null, 1, open.id);
              startRun.run(actorId, name, project, timeNano, 0, 0);
            }
          } else if (action === 'die') {
            const exitCode = /^-?\d+$/.test(attributes.exitCode ?? '') ? Number(attributes.exitCode) : null;
            const latest = open ?? latestRunAt.get(actorId, timeNano);
            if (latest && (!latest.finished || latest.finish_inferred)) finishRun.run(timeNano, exitCode, 0, latest.id);
            else finishWithoutStart.run(actorId, name, project, timeNano, exitCode);
          } else if (open) {
            markOom.run(open.id);
          } else {
            startRun.run(actorId, name, project, null, 1, 0);
          }
        }
        saveCursor.run(timeNano, event.key);
      });
    },

    read(): History {
      prune();
      return {
        runs: completedRuns.all().map(row => ({
          containerId: row.container_id as string,
          name: row.name as string,
          project: row.project as string | null,
          startedAt: row.started === null ? null : isoDate(row.started as string),
          finishedAt: isoDate(row.finished as string),
          finishedAtEstimated: row.finish_inferred === 1,
          exitCode: row.exit_code as number | null,
          oomKilled: row.oom_killed === 1,
        })),
        gaps: completedGaps.all().map(row => ({
          startedAt: isoDate(row.started as string),
          finishedAt: isoDate(row.finished as string),
        })),
      };
    },

    close() {
      db.close();
    },
  };
}
