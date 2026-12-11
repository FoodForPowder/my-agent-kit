import { DatabaseSync, type SQLOutputValue } from 'node:sqlite';
import type { Container, History } from './api.ts';
import type { DockerEvent, ObservedContainer } from './docker.ts';

const nanosPerMs = 1_000_000n;
const retentionMs = 7 * 86_400_000;
const ambiguousFinish = 2;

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
      observed_ns INTEGER,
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

  if (!db.prepare('PRAGMA table_info(runs)').all().some(column => column.name === 'observed_ns')) {
    db.exec('ALTER TABLE runs ADD COLUMN observed_ns INTEGER');
  }

  const saveEvent = db.prepare('INSERT OR IGNORE INTO lifecycle_events VALUES (?, ?, ?)');
  const saveCursor = db.prepare(`
    INSERT INTO event_cursor VALUES (1, ?, ?)
    ON CONFLICT(singleton) DO UPDATE SET time_ns = excluded.time_ns, event_key = excluded.event_key
    WHERE excluded.time_ns >= event_cursor.time_ns
  `);
  const startRun = db.prepare(`
    INSERT INTO runs (container_id, name, project, started_ns, observed_ns, oom_killed, start_inferred)
    VALUES (:containerId, :name, :project, :startedAt, :observedAt, :oomKilled, :startInferred)
  `);
  const getOpen = db.prepare(`
    SELECT id, start_inferred, started_ns IS NOT NULL AS has_start,
      CAST(COALESCE(observed_ns, started_ns) AS TEXT) AS observed
    FROM runs WHERE container_id = ? AND finished_ns IS NULL
      AND COALESCE(started_ns, observed_ns, 0) <= ?
    ORDER BY COALESCE(started_ns, observed_ns) DESC, id DESC LIMIT 1
  `);
  const latestRunAt = db.prepare(`
    SELECT id, finished_ns IS NOT NULL AS finished, finish_inferred, started_ns IS NOT NULL AS has_start,
      CAST(COALESCE(observed_ns, started_ns) AS TEXT) AS observed
    FROM runs WHERE container_id = ? AND COALESCE(started_ns, observed_ns, 0) <= ?
      AND finish_inferred != ${ambiguousFinish}
    ORDER BY COALESCE(started_ns, observed_ns, finished_ns) DESC, id DESC LIMIT 1
  `);
  const confirmInspection = db.prepare(`
    UPDATE runs SET started_ns = COALESCE(started_ns, :startedAt),
      start_inferred = CASE WHEN started_ns IS NULL THEN 1 ELSE start_inferred END,
      observed_ns = MAX(COALESCE(observed_ns, :observedAt), :observedAt)
    WHERE id = :id
  `);
  const confirmStart = db.prepare('UPDATE runs SET started_ns = ?, start_inferred = 0 WHERE id = ?');
  const finishRun = db.prepare('UPDATE runs SET finished_ns = ?, exit_code = ?, finish_inferred = ? WHERE id = ?');
  const finishOtherOpenRuns = db.prepare(`
    UPDATE runs SET finished_ns = :time, finish_inferred = 1
    WHERE container_id = :containerId AND finished_ns IS NULL AND id != :matchedId
      AND COALESCE(started_ns, observed_ns, 0) <= :time
  `);
  // Keep the earlier evidence without counting an ambiguous completion twice.
  const hideAmbiguousRuns = db.prepare(`
    UPDATE runs SET finished_ns = COALESCE(finished_ns, :time), finish_inferred = ${ambiguousFinish}
    WHERE container_id = :containerId AND id != :matchedId
      AND (finished_ns IS NULL OR (finish_inferred = 1 AND finished_ns >= :time))
      AND EXISTS (
        SELECT 1 FROM history_gaps
        WHERE end_ns > COALESCE(runs.observed_ns, runs.started_ns, 0) AND end_ns <= :time
      )
  `);
  const openRuns = db.prepare(`
    SELECT id, container_id, CAST(started_ns AS TEXT) AS started, CAST(observed_ns AS TEXT) AS observed
    FROM runs WHERE finished_ns IS NULL ORDER BY started_ns DESC, id
  `);
  const hasCompletedRun = db.prepare(`
    SELECT 1 FROM runs WHERE container_id = :containerId
      AND (finished_ns > :startedAt OR (finished_ns = :startedAt AND finish_inferred = 0))
    LIMIT 1
  `);
  const finishWithoutStart = db.prepare(`
    INSERT INTO runs (container_id, name, project, finished_ns, exit_code) VALUES (?, ?, ?, ?, ?)
  `);
  const markOom = db.prepare('UPDATE runs SET oom_killed = 1 WHERE id = ?');
  const deleteRun = db.prepare('DELETE FROM runs WHERE id = ?');
  const completedRuns = db.prepare(`
    SELECT container_id, name, project, CAST(started_ns AS TEXT) AS started,
      CAST(finished_ns AS TEXT) AS finished, exit_code, oom_killed, finish_inferred
    FROM runs WHERE finished_ns IS NOT NULL AND finish_inferred != ${ambiguousFinish}
    ORDER BY finished_ns DESC, id DESC
  `);

  const recordGap = db.prepare('INSERT OR IGNORE INTO history_gaps VALUES (?, ?)');
  const hasGap = db.prepare('SELECT 1 FROM history_gaps WHERE end_ns > ? AND end_ns <= ? LIMIT 1');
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
      const observationsById = new Map(observations.map(item => [item.container.id, item]));
      const current = new Map(observationsById);
      transaction(() => {
        const confirmed = new Map<string, SQLOutputValue>();
        for (const run of openRuns.all()) {
          const id = run.container_id as string;
          const startedAt = run.started === null ? null : BigInt(run.started as string);
          const evidenceAt = startedAt ?? (run.observed === null ? null : BigInt(run.observed as string));
          const inspected = observationsById.get(id);
          const inspectedStart = inspected?.startedAt;
          let finishedAt: bigint | null = null;
          if (!inspected && (evidenceAt === null || evidenceAt <= listStartedAt)) finishedAt = observedAt;
          if (inspectedStart != null && evidenceAt !== null && inspectedStart > evidenceAt) finishedAt = inspectedStart;
          if (finishedAt !== null) {
            if (startedAt === null && evidenceAt !== null) {
              hideAmbiguousRuns.run({ time: evidenceAt, containerId: id, matchedId: run.id });
            }
            finishRun.run(finishedAt, null, 1, run.id);
            continue;
          }

          const missingStart = startedAt === null && (evidenceAt === null || evidenceAt <= listStartedAt);
          if (inspectedStart != null && inspected?.container.state !== 'restarting' && (inspectedStart === startedAt || missingStart)) {
            const knownRun = confirmed.get(id);
            if (missingStart && knownRun !== undefined) {
              // An unchanged inspected start identifies a run for the unassigned OOM.
              markOom.run(knownRun);
              deleteRun.run(run.id);
            } else {
              confirmInspection.run({ id: run.id, startedAt: inspectedStart, observedAt: listStartedAt });
              confirmed.set(id, run.id);
            }
          }
          current.delete(id);
        }
        for (const { container, startedAt } of current.values()) {
          if (container.state !== 'restarting' && startedAt !== null && !hasCompletedRun.get({ containerId: container.id, startedAt })) {
            startRun.run({ containerId: container.id, name: container.name, project: container.project,
              startedAt, observedAt: listStartedAt, oomKilled: 0, startInferred: 1 });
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
          // A run observed before a gap could have been replaced by another run of the same container.
          const canLink = (run: Record<string, SQLOutputValue>) =>
            !hasGap.get(BigInt((run.observed as string | null) ?? '0'), timeNano);
          if (action === 'start') {
            if (canConfirmInferredStart && open?.start_inferred === 1 && canLink(open)) {
              confirmStart.run(timeNano, open.id);
            } else {
              finishOtherOpenRuns.run({ time: timeNano, containerId: actorId, matchedId: 0 });
              startRun.run({ containerId: actorId, name, project,
                startedAt: timeNano, observedAt: timeNano, oomKilled: 0, startInferred: 0 });
            }
          } else if (action === 'die') {
            const exitCode = /^-?\d+$/.test(attributes.exitCode ?? '') ? Number(attributes.exitCode) : null;
            const latest = open ?? latestRunAt.get(actorId, timeNano);
            const matched = latest && (!latest.finished || latest.finish_inferred) && canLink(latest) ? latest : undefined;
            const finish = { time: timeNano, containerId: actorId, matchedId: matched?.id ?? 0 };
            if (!matched?.has_start) hideAmbiguousRuns.run(finish);
            finishOtherOpenRuns.run(finish);
            if (matched) finishRun.run(timeNano, exitCode, 0, matched.id);
            else finishWithoutStart.run(actorId, name, project, timeNano, exitCode);
          } else if (open && canLink(open)) {
            markOom.run(open.id);
          } else {
            startRun.run({ containerId: actorId, name, project,
              startedAt: null, observedAt: timeNano, oomKilled: 1, startInferred: 0 });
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
