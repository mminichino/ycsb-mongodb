# MongoDB YCSB 1.0.3
This package is a YCSB implementation to test MongoDB. It is based on YCSB core 0.18.9.

## Requirements
- Java 17 JRE or JDK
- Linux, macOS, or Windows load generator system (8 cores / 32GB RAM minimum recommended)
- MongoDB Community, Enterprise, or Atlas

## Quickstart

### 1. Set up YCSB
Download the distribution to begin testing.
```
curl -OLs https://github.com/mminichino/ycsb-mongodb/releases/download/v1.0.3/ycsb-mongodb-1.0.3.zip
```
```
unzip ycsb-mongodb-1.0.0.zip
```
```
cd ycsb-mongodb-1.0.0
```
Edit the `conf/db.properties` properties file to configure database settings.<br>
On Linux/macOS:
```
vi conf/db.properties
```
On Windows:
```
notepad conf\db.properties
```
To run all test scenarios:<br>
On Linux/macOS:
```
bin/ycsb-mongodb
```
On Windows:
```
bin\ycsb-mongodb.bat
```

## MongoDB Configuration Parameters

- `mongodb.host` — Hostname(s); comma-separated for multiple hosts (default: `localhost`)
- `mongodb.port` — Port (default: `27017`; omitted when `mongodb.srv=true`)
- `mongodb.database` — Database name (default: `ycsb`)
- `mongodb.collection` — Collection name (default: `usertable`)
- `mongodb.mode` — Record store: `native` (default, MongoDB sessions with causal consistency) or `standard` (cross-platform compatible with DocumentDB and similar)
- `mongodb.username` / `mongodb.password` — Optional credentials for the connection URI
- `mongodb.writeConcern` — Write concern: `unacknowledged`, `acknowledged`, `journaled`, `replica_acknowledged`, `majority`
- `mongodb.readPreference` — Read preference added to the URI (default: `secondaryPreferred`)
- `mongodb.read.fallbackPrimary` — On point-read miss, retry against primary (default: `false`)
- `mongodb.replicaSet` — Replica set name added to the URI when set
- `mongodb.srv` — Use `mongodb+srv` scheme when `true` (default: `false`)
- `mongodb.tls` — Enable TLS when `true` (default: `false`)
- `mongodb.tls.verify` — Verify TLS certificates when `true`; when `false`, trust all certificates (default: `true`)
- `retryWrites` — `retryWrites` URI option (default: `false`)
- `mongodb.sharded` — Enable sharding setup during test prep (`true` / `false`)
- `mongodb.debug` — Override logging to DEBUG level (`true` / `false`, default: `false`)
- `batchsize` — Insert batch size (default: `1`)
- `mongodb.upsert` — Use upsert for inserts (`true` / `false`)
