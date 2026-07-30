# MongoDB YCSB 1.0.0
This package is a YCSB implementation to test MongoDB. It is based on YCSB core 0.18.4.

## Requirements
- Java 17 JRE or JDK
- Linux, macOS, or Windows load generator system (8 cores / 32GB RAM minimum recommended)
- MongoDB Community, Enterprise, or Atlas

## Quickstart

### 1. Set up YCSB
Download the distribution to begin testing.
```
curl -OLs https://github.com/mminichino/ycsb-mongodb/releases/download/v1.0.0/ycsb-mongodb-1.0.0.zip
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

- `mongodb.url` — MongoDB URI / connection string (default: `mongodb://localhost:27017`)
- `mongodb.database` — Database name (default: `ycsb`)
- `mongodb.collection` — Collection name (default: `usertable`)
- `mongodb.writeConcern` — Write concern: `unacknowledged`, `acknowledged`, `journaled`, `replica_acknowledged`, `majority`
- `mongodb.readPreference` — Read preference: `primary`, `primary_preferred`, `secondary`, `secondary_preferred`, `nearest`
- `mongodb.sharded` — Enable sharding setup during test prep (`true` / `false`)
- `batchsize` — Insert batch size (default: `1`)
- `mongodb.upsert` — Use upsert for inserts (`true` / `false`)
