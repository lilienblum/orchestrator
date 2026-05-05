CREATE TABLE IF NOT EXISTS hosts (
	id TEXT PRIMARY KEY,
	cpu_millis INTEGER NOT NULL CHECK (cpu_millis > 0),
	memory_mib INTEGER NOT NULL CHECK (memory_mib > 0),
	disk_gib INTEGER NOT NULL CHECK (disk_gib > 0),
	cpu_overcommit_milli INTEGER NOT NULL CHECK (cpu_overcommit_milli > 0),
	enabled INTEGER NOT NULL CHECK (enabled IN (0, 1))
);

CREATE TABLE IF NOT EXISTS machines (
	id TEXT PRIMARY KEY,
	state TEXT NOT NULL,
	cpu_millis INTEGER NOT NULL CHECK (cpu_millis > 0),
	memory_mib INTEGER NOT NULL CHECK (memory_mib > 0),
	disk_gib INTEGER NOT NULL CHECK (disk_gib > 0),
	assigned_host_id TEXT REFERENCES hosts(id),
	rejection_reason TEXT NOT NULL DEFAULT '',
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL
);
