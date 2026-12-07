# FireSync Development

Local setup for working on FireSync. To run a migration, start with the [README](../README.md).

## Local source MongoDB

FireSync reads from a replica set or a sharded cluster, because change streams need one. For local development, a single-node replica set is enough.

### With Docker

From the repository root, start the replica set that the end-to-end tests use:

```bash
docker compose -f test-infra/docker/docker-compose.replicaset.yml up -d
```

It runs MongoDB 7.0 as replica set `rs0` on `127.0.0.1:27017`. Use `mongodb://127.0.0.1:27017/?replicaSet=rs0` as the source connection string and pass `-allow-insecure-transport` (since the local Docker topology does not configure TLS). Stop it and delete its data with:

```bash
docker compose -f test-infra/docker/docker-compose.replicaset.yml down -v
```

The same directory has a sharded cluster in `docker-compose.sharded.yml`.

### With a local `mongod`

1. Start MongoDB with the replica set option:

   ```bash
   mongod --replSet rs0 --dbpath /path/to/data/directory
   ```

2. Initialize the replica set:

   ```bash
   mongosh
   > rs.initiate()
   ```

3. Verify the replica set status:

   ```bash
   > rs.status()
   ```
