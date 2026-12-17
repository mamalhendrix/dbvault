# DBVault
Web UI for backing up PostgreSQL, MySQL/MariaDB, MongoDB and SQL Server to local disk or S3 (AWS, MinIO, R2...).

    docker compose up -d --build     # then open http://localhost:8080  (admin / change-me)

- Postgres: custom-format `.dump` (restore with pg_restore) or `pg_dumpall` `.sql.gz` when no database is given
- MySQL: `mysqldump` `.sql.gz`, consistent snapshot (InnoDB)
- MongoDB: `mongodump` gzip archive (restore with mongorestore --archive --gzip)
- SQL Server: native `BACKUP DATABASE` `.bak`. SQL Server writes the file itself, so mount its
  /var/opt/mssql/backup volume into this container at /mssql-share (see docker-compose.yml).
- Retention keeps the newest N successful backups per job. Cron uses standard 5-field syntax.
- Job credentials live in /data/jobs.json in plain text: protect the volume and put the app behind HTTPS.
- Use a client version >= your server version for pg_dump (the image ships PostgreSQL 15 tools).

## Restore
History > Restore on any successful backup. The form is prefilled with the job's connection; change host or
database name to restore somewhere else (PostgreSQL, MySQL and SQL Server create a missing database, MongoDB maps
namespaces). Restoring into an existing database overwrites it. SQL Server restores use the same /mssql-share mount
as backups. Restores appear in History next to backups.

## Notifications
Notifications tab: set a webhook URL (Slack, Discord and generic JSON receivers) and/or SMTP email. Each job picks
"only on failure" (default), "on success and failure" or "never". Applies to both backups and restores.

## Explorer
Explorer tab: pick a saved job as the connection, browse databases, tables/views and collections, page through rows,
see column structure, and run queries. It reuses the job's credentials and the same login. SQL console is read-only
by default (single SELECT/SHOW/DESCRIBE/EXPLAIN; PostgreSQL and MySQL sessions are also set read-only at the database).
Tick "Allow writes" to run anything else. MongoDB console takes JSON, e.g.
`{"collection":"users","filter":{"age":{"$gt":30}},"sort":[["name",1]],"limit":50}` or `{"collection":"users","pipeline":[...]}`.
Results are capped at 500 rows and queries time out after 30 s. For real protection use a read-only database user in the job.
